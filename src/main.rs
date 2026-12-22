extern crate core;

use bytes::Bytes;
use clap::{Parser, ValueEnum};
use dotenvy::Substitutor;
use http_body_util::Full;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioTimer};
use lambda_extension::{LambdaTelemetryRecord, NextEvent};
use rotel::aws_api::creds::AwsCreds;
use rotel::bounded_channel::bounded;
use rotel::init::agent::Agent;
use rotel::init::args::{AgentRun, Exporter};
use rotel::init::misc::bind_endpoints;
use rotel::init::parse;
use rotel::init::wait;
use rotel::listener::Listener;
use rotel::topology::flush_control::{FlushBroadcast, FlushSender};
use rotel_extension::env::{EnvArnParser, resolve_secrets};
use rotel_extension::lambda;
use rotel_extension::lambda::platform_logs::{PlatformLogs, parse_platform_logs};
use rotel_extension::lambda::telemetry_api::TelemetryAPI;
use rotel_extension::lifecycle::flush_control::{
    Clock, DEFAULT_FLUSH_INTERVAL_MILLIS, FlushControl, FlushMode, FlushPolicy,
};
use rotel_extension::lifecycle::shutdown_drain::{InvocationTracker, wait_for_last_report};
use rustls::crypto::CryptoProvider;
use std::collections::HashMap;
use std::env;
use std::net::SocketAddr;
use std::ops::Add;
use std::process::ExitCode;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::task::JoinSet;
use tokio::time::{Instant, Interval, timeout, timeout_at};
use tokio::{pin, select};
use tokio_util::sync::CancellationToken;
use tower_http::BoxError;
use tracing::level_filters::LevelFilter;
use tracing::{debug, error, info, warn};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::{EnvFilter, Registry};

pub const SENDING_QUEUE_SIZE: usize = 10;

//
// todo: these constants should be configurable

pub const LOGS_QUEUE_SIZE: usize = 50;

pub const FLUSH_LOGS_TIMEOUT_MILLIS: u64 = 100; // can be short, simply forces biased select ordering
pub const FLUSH_PIPELINE_TIMEOUT_MILLIS: u64 = 500;
pub const FLUSH_EXPORTERS_TIMEOUT_MILLIS: u64 = 3_000;

// Lambda gives external extensions two seconds in total to shut down. Spend most of it
// exporting what is still buffered, and keep the rest for tearing down the pipelines.
pub const SHUTDOWN_TOTAL_MILLIS: u64 = 2_000;
// Lambda can deliver the last invocation's records after SHUTDOWN, so wait for its report first.
pub const SHUTDOWN_DRAIN_TIMEOUT_MILLIS: u64 = 300;
// The flush ends at this point after SHUTDOWN, so it also gets the time the wait did not use.
pub const SHUTDOWN_FLUSH_DEADLINE_MILLIS: u64 = 1_400;

#[derive(Debug, Parser)]
#[command(name = "rotel-lambda-extension")]
#[command(bin_name = "rotel-lambda-extension")]
struct Arguments {
    #[arg(long, env = "ROTEL_TELEMETRY_ENDPOINT", default_value = "0.0.0.0:8990", value_parser = parse::parse_endpoint)]
    telemetry_endpoint: SocketAddr,

    #[arg(
        value_enum,
        long,
        global = true,
        env = "ROTEL_LOG_FORMAT",
        default_value = "text"
    )]
    /// Log format
    log_format: LogFormatArg,

    #[arg(long, global = true, env = "ROTEL_ENVIRONMENT", default_value = "dev")]
    /// Environment
    environment: String,

    #[arg(
        value_enum,
        long,
        env = "ROTEL_LAMBDA_FLUSH_MODE",
        default_value = "adaptive"
    )]
    /// When to export: `adaptive` switches to periodic flushing at the start of
    /// invocations once the invocation rate is regular; `after-call` always flushes
    /// after the response, so nothing is buffered while the environment is frozen.
    lambda_flush_mode: LambdaFlushModeArg,

    #[arg(
        long,
        env = "ROTEL_LAMBDA_FORWARD_FUNCTION_LOGS",
        default_value_t = true,
        action = clap::ArgAction::Set,
        value_parser = clap::builder::BoolishValueParser::new()
    )]
    /// Export the function's stdout and stderr as logs. Turn this off when the
    /// function already exports its logs over OTLP, or every line arrives twice.
    lambda_forward_function_logs: bool,

    #[arg(
        long,
        env = "ROTEL_LAMBDA_PLATFORM_LOGS",
        default_value = "",
        value_parser = parse_platform_logs
    )]
    /// Lambda platform records to export as log lines, comma separated: start, end,
    /// report, init-start, init-runtime-done, init-report, logs-dropped or all. None
    /// by default.
    lambda_platform_logs: PlatformLogs,

    // This is ignored in these options, but we keep it here to avoid an error on unknown
    // options
    #[arg(long)]
    env_file: Option<String>,

    #[command(flatten)]
    agent_args: Box<AgentRun>,
}

// Minimal option to allow us to parse out the env from a file
#[derive(Debug, Parser)]
#[clap(ignore_errors = true)]
struct EnvFileArguments {
    #[arg(long, env = "ROTEL_ENV_FILE")]
    env_file: Option<String>,
}

#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Debug, ValueEnum)]
pub enum LogFormatArg {
    Text,
    Json,
}

#[derive(Copy, Clone, PartialEq, Eq, Debug, ValueEnum)]
pub enum LambdaFlushModeArg {
    Adaptive,
    AfterCall,
}

impl From<LambdaFlushModeArg> for FlushPolicy {
    fn from(arg: LambdaFlushModeArg) -> Self {
        match arg {
            LambdaFlushModeArg::Adaptive => FlushPolicy::Adaptive,
            LambdaFlushModeArg::AfterCall => FlushPolicy::AfterCall,
        }
    }
}

fn main() -> ExitCode {
    let start_time = Instant::now();

    let env_opt = EnvFileArguments::parse();
    if let Some(env_file) = env_opt.env_file {
        if let Err(e) = load_env_file(&env_file) {
            eprintln!("Can not load envfile: {}", e);
            return ExitCode::FAILURE;
        }
    }

    let opt = Arguments::parse();

    let _guard = match setup_logging() {
        Ok(guard) => guard,
        Err(e) => {
            eprintln!("ERROR: failed to setup logging: {}", e);
            return ExitCode::FAILURE;
        }
    };

    let agent = opt.agent_args;
    let mut port_map = match bind_endpoints(&[
        agent.otlp_receiver.otlp_grpc_endpoint,
        agent.otlp_receiver.otlp_http_endpoint,
        opt.telemetry_endpoint,
    ]) {
        Ok(ports) => ports,
        Err(e) => {
            eprintln!("ERROR: {}", e);

            return ExitCode::from(1);
        }
    };

    // Remove this, the rest are passed to the agent
    let telemetry_listener = port_map.remove(&opt.telemetry_endpoint).unwrap();

    match run_extension(
        start_time,
        agent,
        port_map,
        telemetry_listener,
        &opt.environment,
        opt.lambda_flush_mode.into(),
        opt.lambda_forward_function_logs,
        opt.lambda_platform_logs,
    ) {
        Ok(_) => {}
        Err(e) => {
            error!(error = ?e, "Failed to run agent.");
            return ExitCode::from(1);
        }
    }

    ExitCode::SUCCESS
}

fn load_env_file(env_file: &String) -> Result<(), BoxError> {
    let subs = load_env_file_updates(env_file)?;

    for (key, val) in subs {
        unsafe { env::set_var(key, val) }
    }

    Ok(())
}

fn load_env_file_updates(env_file: &String) -> Result<Vec<(String, String)>, BoxError> {
    let mut updates = Vec::new();
    for item in dotenvy::from_filename_iter_custom_sub(env_file, ArnEnvSubstitutor {})
        .map_err(|e| format!("failed to open env file {}: {}", env_file, e))?
    {
        let (key, val) = item.map_err(|e| format!("unable to parse line: {}", e))?;
        updates.push((key, val))
    }

    Ok(updates)
}

#[derive(Clone)]
struct ArnEnvSubstitutor;
impl Substitutor for ArnEnvSubstitutor {
    fn substitute(&self, val: &str) -> Option<String> {
        // We'll expand this later
        if val.starts_with("arn:") {
            // need to escape curly braces
            return Some(format!("${{{}}}", val));
        }

        // Fall back to normal env expansion
        match std::env::var(val) {
            Ok(s) => Some(s),
            Err(_) => None,
        }
    }
}

#[tokio::main]
#[allow(clippy::too_many_arguments)]
async fn run_extension(
    start_time: Instant,
    mut agent_args: Box<AgentRun>,
    port_map: HashMap<SocketAddr, Listener>,
    telemetry_listener: Listener,
    env: &String,
    flush_policy: FlushPolicy,
    forward_function_logs: bool,
    platform_logs: PlatformLogs,
) -> Result<(), BoxError> {
    let mut tapi_join_set = JoinSet::new();
    let mut agent_join_set = JoinSet::new();

    let client = build_hyper_client();

    let (bus_tx, mut bus_rx) = bounded(10);
    let (logs_tx, logs_rx) = bounded(LOGS_QUEUE_SIZE);

    let aws_creds = AwsCreds::from_env();

    //
    // Resolve secrets
    //
    let es = EnvArnParser::new();
    let mut secure_arns = es.extract_arns_from_env();
    if !secure_arns.is_empty() {
        if CryptoProvider::get_default().is_none() {
            rustls::crypto::aws_lc_rs::default_provider()
                .install_default()
                .unwrap();
        }

        resolve_secrets(aws_creds.clone(), &mut secure_arns).await?;
        es.update_env_arn_secrets(secure_arns);

        // We must reparse arguments now that the environment has been updated
        agent_args = Arguments::parse().agent_args;
    }

    let r = match lambda::api::register(client.clone()).await {
        Ok(r) => r,
        Err(e) => return Err(format!("Failed to register extension: {}", e).into()),
    };

    let (mut flush_logs_tx, flush_logs_sub) = FlushBroadcast::new().into_parts();
    let (mut flush_pipeline_tx, flush_pipeline_sub) = FlushBroadcast::new().into_parts();
    let (mut flush_exporters_tx, flush_exporters_sub) = FlushBroadcast::new().into_parts();

    let agent_cancel = CancellationToken::new();
    {
        // We control flushing manually, so set this to zero to disable the batch timer
        agent_args.batch.batch_timeout = Duration::ZERO;

        // Catch the default no config mode and default to the blackhole exporter
        // instead of failing to start
        if agent_args.exporter.is_none() && agent_args.exporters.is_none() {
            if agent_args.otlp_exporter.base.endpoint.is_none()
                && agent_args.otlp_exporter.base.traces_endpoint.is_none()
                && agent_args.otlp_exporter.base.metrics_endpoint.is_none()
                && agent_args.otlp_exporter.base.logs_endpoint.is_none()
            {
                // todo: We should be able to startup with no config and not fail, identify best
                // default mode.
                info!("Automatically selecting blackhole exporter due to missing endpoint configs");
                agent_args.exporter = Some(Exporter::Blackhole);
            }
        }

        let agent = Agent::new(agent_args, port_map, SENDING_QUEUE_SIZE, env.clone())
            .with_logs_rx(logs_rx, flush_logs_sub)
            .with_pipeline_flush(flush_pipeline_sub)
            .with_exporters_flush(flush_exporters_sub);
        let token = agent_cancel.clone();
        let agent_fut = async move { agent.run(token).await };

        agent_join_set.spawn(agent_fut);
    };

    if let Err(e) = lambda::api::telemetry_subscribe(
        client.clone(),
        &r.extension_id,
        &telemetry_listener.bound_address()?,
        forward_function_logs,
    )
    .await
    {
        return Err(format!("Failed to subscribe to telemetry: {}", e).into());
    }

    let telemetry = TelemetryAPI::new(telemetry_listener, logs_tx, platform_logs);
    let telemetry_cancel = CancellationToken::new();
    {
        let token = telemetry_cancel.clone();
        let telemetry_fut = async move { telemetry.run(bus_tx.clone(), token).await };
        tapi_join_set.spawn(telemetry_fut)
    };

    // Set up our global flush interval, will be reset when we flush periodically
    let mut default_flush_interval =
        tokio::time::interval(Duration::from_millis(DEFAULT_FLUSH_INTERVAL_MILLIS));
    default_flush_interval.tick().await; // first tick is instant

    info!(
        "Rotel Lambda Extension started in {}ms",
        start_time.elapsed().as_millis()
    );

    // Must perform next_request to get the first INVOKE call
    let next_evt = match lambda::api::next_request(client.clone(), &r.extension_id).await {
        Ok(evt) => evt,
        Err(e) => return Err(format!("Failed to read next event: {}", e).into()),
    };
    let mut tracker = InvocationTracker::default();
    handle_next_response(next_evt, &mut tracker);

    info!(?flush_policy, forward_function_logs, "Using flush policy");
    let mut flush_control = FlushControl::with_policy(SystemClock {}, flush_policy);

    'outer: loop {
        let mode = flush_control.pick();
        let should_shutdown;

        match mode {
            FlushMode::AfterCall => {
                'inner: loop {
                    //
                    // We must flush after every invocation
                    //
                    select! {
                        msg = bus_rx.next() => {
                            if let Some(evt) = msg {
                                tracker.observe(&evt.record);
                                if let LambdaTelemetryRecord::PlatformRuntimeDone {..} = evt.record {
                                    break 'inner;
                                }
                            }
                        },
                        e = wait::wait_for_any_task(&mut tapi_join_set) => {
                            match e {
                                Ok(()) => warn!("Unexpected early exit of TelemetryAPI."),
                                Err(e) => return Err(e),
                            }
                        },
                        e = wait::wait_for_any_task(&mut agent_join_set) => {
                            match e {
                                Ok(()) => warn!("Unexpected early exit of extension."),
                                Err(e) => return Err(e),
                            }
                        },
                        _ = default_flush_interval.tick() => {
                            force_flush(&mut flush_logs_tx, &mut flush_pipeline_tx, &mut flush_exporters_tx, &mut default_flush_interval).await;
                        }
                    }
                }

                //
                // Force a flush
                //
                force_flush(
                    &mut flush_logs_tx,
                    &mut flush_pipeline_tx,
                    &mut flush_exporters_tx,
                    &mut default_flush_interval,
                )
                .await;

                debug!("Received a platform runtime done message, invoking next request");
                let next_evt =
                    match lambda::api::next_request(client.clone(), &r.extension_id).await {
                        Ok(evt) => evt,
                        Err(e) => return Err(format!("Failed to read next event: {}", e).into()),
                    };

                should_shutdown = handle_next_response(next_evt, &mut tracker);
            }
            FlushMode::Periodic(mut control) => {
                // Check if we need to force a flush, this should happen concurrently with the
                // function invocation.
                if control.should_flush() {
                    force_flush(
                        &mut flush_logs_tx,
                        &mut flush_pipeline_tx,
                        &mut flush_exporters_tx,
                        &mut default_flush_interval,
                    )
                    .await;
                }

                let next_event_fut = lambda::api::next_request(client.clone(), &r.extension_id);
                pin!(next_event_fut);

                'periodic_inner: loop {
                    select! {
                        biased;

                        next_resp = &mut next_event_fut => {
                            // Reset the default flush timer on invocation, since we are checking whether to flush
                            // at the top of the invocation anyways
                            default_flush_interval.reset();

                            match next_resp {
                                Err(e) => return Err(format!("Failed to read next event: {}", e).into()),
                                Ok(next_evt) => {
                                    should_shutdown = handle_next_response(next_evt, &mut tracker);

                                    break 'periodic_inner;
                                }

                            }
                        }

                        msg = bus_rx.next() => {
                            if let Some(evt) = msg {
                                tracker.observe(&evt.record);
                            }
                        },

                        e = wait::wait_for_any_task(&mut tapi_join_set) => {
                            match e {
                                Ok(()) => warn!("Unexpected early exit of TelemetryAPI."),
                                Err(e) => return Err(e),
                            }
                        },

                        e = wait::wait_for_any_task(&mut agent_join_set) => {
                            match e {
                                Ok(()) => warn!("Unexpected early exit of extension."),
                                Err(e) => return Err(e),
                            }
                        },

                        _ = default_flush_interval.tick() => {
                            force_flush(&mut flush_logs_tx, &mut flush_pipeline_tx, &mut flush_exporters_tx, &mut default_flush_interval).await;
                        }
                    }
                }
            }
        }

        if should_shutdown {
            info!("Shutdown received, exiting");
            break 'outer;
        }
    }

    // We have two seconds to completely shutdown
    let shutdown_start = Instant::now();
    let final_stop = shutdown_start.add(Duration::from_millis(SHUTDOWN_TOTAL_MILLIS));

    if !wait_for_last_report(
        &mut tracker,
        &mut bus_rx,
        Duration::from_millis(SHUTDOWN_DRAIN_TIMEOUT_MILLIS),
    )
    .await
    {
        warn!("Timed out waiting for the last invocation's report on shutdown");
    }

    // Export what is still buffered (in periodic mode, up to one flush interval of
    // telemetry) before the pipelines are cancelled; otherwise it is dropped.
    if timeout_at(
        shutdown_start.add(Duration::from_millis(SHUTDOWN_FLUSH_DEADLINE_MILLIS)),
        force_flush(
            &mut flush_logs_tx,
            &mut flush_pipeline_tx,
            &mut flush_exporters_tx,
            &mut default_flush_interval,
        ),
    )
    .await
    .is_err()
    {
        warn!("Timed out flushing telemetry on shutdown");
    }

    // Wait up to 500ms for the TelemetryAPI to shutdown, this will stop the logs pipeline
    telemetry_cancel.cancel();
    wait::wait_for_tasks_with_timeout(&mut tapi_join_set, Duration::from_millis(500)).await?;

    agent_cancel.cancel();

    // Wait for agent
    wait::wait_for_tasks_with_deadline(&mut agent_join_set, final_stop).await?;

    Ok(())
}

async fn force_flush(
    logs_tx: &mut FlushSender,
    pipeline_tx: &mut FlushSender,
    exporters_tx: &mut FlushSender,
    default_flush: &mut Interval,
) {
    let start = Instant::now();
    match timeout(
        Duration::from_millis(FLUSH_LOGS_TIMEOUT_MILLIS),
        logs_tx.broadcast(None),
    )
    .await
    {
        Err(_) => {
            warn!("timeout waiting to logs");
            return;
        }
        Ok(Err(e)) => {
            warn!("failed to flush logs: {}", e);
            return;
        }
        _ => {}
    }
    let duration = Instant::now().duration_since(start);
    debug!(?duration, "finished flushing logs");

    let start = Instant::now();
    match timeout(
        Duration::from_millis(FLUSH_PIPELINE_TIMEOUT_MILLIS),
        pipeline_tx.broadcast(None),
    )
    .await
    {
        Err(_) => {
            warn!("timeout waiting to flush pipelines");
            return;
        }
        Ok(Err(e)) => {
            warn!("failed to flush pipelines: {}", e);
            return;
        }
        _ => {}
    }
    let duration = Instant::now().duration_since(start);
    debug!(?duration, "finished flushing pipeline");

    let start = Instant::now();
    match timeout(
        Duration::from_millis(FLUSH_EXPORTERS_TIMEOUT_MILLIS),
        exporters_tx.broadcast(None),
    )
    .await
    {
        Err(_) => {
            warn!("timeout waiting to flush exporters");
            return;
        }
        Ok(Err(e)) => {
            warn!("failed to flush exporters: {}", e);
            return;
        }
        _ => {}
    }
    let duration = Instant::now().duration_since(start);
    debug!(?duration, "finished flushing exporters");
    default_flush.reset();
}

fn handle_next_response(evt: NextEvent, tracker: &mut InvocationTracker) -> bool {
    match evt {
        NextEvent::Invoke(invoke) => {
            debug!("Received an invoke request: {:?}", invoke);
            tracker.invoked(&invoke.request_id);
        }
        NextEvent::Shutdown(_) => return true,
    }

    false
}

type LoggerGuard = tracing_appender::non_blocking::WorkerGuard;

// todo: match logging to the recommended lambda extension approach
fn setup_logging() -> Result<LoggerGuard, BoxError> {
    let (non_blocking_writer, guard) = tracing_appender::non_blocking(std::io::stdout());

    let filter = EnvFilter::builder()
        .with_default_directive(LevelFilter::INFO.into())
        .from_env()?
        .add_directive("opentelemetry=warn".parse()?)
        .add_directive("opentelemetry_sdk=warn".parse()?);

    let is_json = env::var("AWS_LAMBDA_LOG_FORMAT")
        .unwrap_or_default()
        .to_uppercase()
        == "JSON";

    let layer = tracing_subscriber::fmt::layer()
        .with_writer(non_blocking_writer)
        // disable printing of the module
        .with_target(false)
        // cloudwatch will add time
        .without_time()
        // cloudwatch doesn't play nice with escape codes
        .with_ansi(false);

    if is_json {
        let file_layer = layer.json();

        let subscriber = Registry::default().with(filter).with(file_layer);
        tracing::subscriber::set_global_default(subscriber).unwrap();
    } else {
        let file_layer = layer.compact();

        let subscriber = Registry::default().with(filter).with(file_layer);
        tracing::subscriber::set_global_default(subscriber).unwrap();
    }

    Ok(guard)
}

fn build_hyper_client() -> Client<HttpConnector, Full<Bytes>> {
    hyper_util::client::legacy::Client::builder(TokioExecutor::new())
        // todo: make configurable
        .pool_idle_timeout(Duration::from_secs(30))
        .pool_max_idle_per_host(5)
        .timer(TokioTimer::new())
        .build::<_, Full<Bytes>>(HttpConnector::new())
}

#[cfg(test)]
mod test {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[test]
    fn test_env_var_subs() {
        let tf = write_env_file(vec![
            "ROTEL_FOO=nottouched",
            "ROTEL_SUB=\"Bearer ${TOKEN}\"",
            "ROTEL_DOUBLE_SUB=${TEAM}-${TOKEN}",
            "ROTEL_ESCAPED=\"NotMe\\${TEAM}\"",
        ]);

        unsafe { std::env::set_var("TOKEN", "123abc") };
        unsafe { std::env::set_var("TEAM", "frontend") };

        let tf_path = tf.path().to_str().unwrap().to_string();
        let updates = load_env_file_updates(&tf_path).unwrap();

        assert_eq!(
            vec![
                ("ROTEL_FOO".to_string(), "nottouched".to_string()),
                ("ROTEL_SUB".to_string(), "Bearer 123abc".to_string()),
                (
                    "ROTEL_DOUBLE_SUB".to_string(),
                    "frontend-123abc".to_string()
                ),
                ("ROTEL_ESCAPED".to_string(), "NotMe${TEAM}".to_string())
            ],
            updates
        );
    }

    fn write_env_file(envs: Vec<&str>) -> NamedTempFile {
        let mut tf = NamedTempFile::new().unwrap();

        for env in envs {
            tf.write_all(format!("{}\n", env).as_ref()).unwrap();
        }
        tf.flush().unwrap();

        tf
    }
}

#[derive(Clone)]
struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    }
}
