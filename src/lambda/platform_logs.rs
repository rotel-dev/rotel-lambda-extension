use clap::ValueEnum;
use lambda_extension::{LambdaTelemetryRecord, Status};
use opentelemetry_proto::tonic::logs::v1::SeverityNumber;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

/// Lambda platform record types that can be exported as log lines.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, ValueEnum)]
pub enum PlatformLogType {
    Start,
    End,
    Report,
    InitStart,
    InitRuntimeDone,
    InitReport,
    LogsDropped,
    All,
}

/// A platform record rendered as a log line, in the text format CloudWatch shows. For
/// records CloudWatch does not show, the format follows the OpenTelemetry collector's
/// `telemetryapi` receiver.
#[derive(Clone, Debug, PartialEq)]
pub struct PlatformLog {
    pub message: String,
    pub request_id: Option<String>,
    pub severity: SeverityNumber,
}

/// The status of a `platform.initReport` record. lambda-extension 1.0.3 does not parse
/// it, so it is read from the raw record.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitReportStatus {
    pub status: Option<String>,
    pub error_type: Option<String>,
}

#[derive(Deserialize)]
struct RawTelemetry {
    #[serde(rename = "type")]
    record_type: String,
    #[serde(default)]
    record: serde_json::Value,
}

/// Reads the status of each `platform.initReport` record in a Telemetry API batch, by
/// position in the batch.
pub fn init_report_statuses(body: &[u8]) -> Vec<Option<InitReportStatus>> {
    let Ok(events) = serde_json::from_slice::<Vec<RawTelemetry>>(body) else {
        return vec![];
    };
    events
        .into_iter()
        .map(|event| {
            if event.record_type == "platform.initReport" {
                serde_json::from_value(event.record).ok()
            } else {
                None
            }
        })
        .collect()
}

#[derive(Clone, Debug, Default)]
pub struct PlatformLogs {
    types: HashSet<PlatformLogType>,
}

/// Parses a comma-separated list of record types. Case and spaces around a type are
/// ignored, and an empty value selects none.
pub fn parse_platform_logs(value: &str) -> Result<PlatformLogs, String> {
    let types = value
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(|name| {
            PlatformLogType::from_str(name, true).map_err(|_| {
                format!(
                    "unknown platform log type '{}', expected a comma-separated list of: {}",
                    name,
                    platform_log_type_names().join(", ")
                )
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(PlatformLogs::new(&types))
}

fn platform_log_type_names() -> Vec<String> {
    PlatformLogType::value_variants()
        .iter()
        .filter_map(|t| t.to_possible_value())
        .map(|v| v.get_name().to_string())
        .collect()
}

impl PlatformLogs {
    pub fn new(types: &[PlatformLogType]) -> Self {
        Self {
            types: types.iter().copied().collect(),
        }
    }

    pub fn enabled(&self, log_type: PlatformLogType) -> bool {
        self.types.contains(&PlatformLogType::All) || self.types.contains(&log_type)
    }

    pub fn to_log<L>(
        &self,
        record: &LambdaTelemetryRecord<L>,
        init_report_status: Option<&InitReportStatus>,
    ) -> Option<PlatformLog> {
        if self.types.is_empty() {
            return None;
        }

        match record {
            LambdaTelemetryRecord::PlatformStart {
                request_id,
                version,
                ..
            } if self.enabled(PlatformLogType::Start) => Some(PlatformLog {
                message: with_version(format!("START RequestId: {}", request_id), version),
                request_id: Some(request_id.clone()),
                severity: SeverityNumber::Info,
            }),
            LambdaTelemetryRecord::PlatformRuntimeDone {
                request_id, status, ..
            } if self.enabled(PlatformLogType::End) => Some(PlatformLog {
                message: format!("END RequestId: {}", request_id),
                request_id: Some(request_id.clone()),
                severity: status_severity(status),
            }),
            LambdaTelemetryRecord::PlatformReport {
                request_id,
                status,
                error_type,
                metrics,
                ..
            } if self.enabled(PlatformLogType::Report) => {
                let mut message = format!(
                    "REPORT RequestId: {} Duration: {:.2} ms Billed Duration: {} ms Memory Size: {} MB Max Memory Used: {} MB",
                    request_id,
                    metrics.duration_ms,
                    metrics.billed_duration_ms,
                    metrics.memory_size_mb,
                    metrics.max_memory_used_mb
                );
                if let Some(init_duration_ms) = metrics.init_duration_ms {
                    message.push_str(&format!(" Init Duration: {:.2} ms", init_duration_ms));
                }
                if let Some(restore_duration_ms) = metrics.restore_duration_ms {
                    message.push_str(&format!(" Restore Duration: {:.2} ms", restore_duration_ms));
                }
                push_status(&mut message, status, error_type);
                Some(PlatformLog {
                    message,
                    request_id: Some(request_id.clone()),
                    severity: status_severity(status),
                })
            }
            LambdaTelemetryRecord::PlatformInitStart {
                runtime_version,
                runtime_version_arn,
                ..
            } if self.enabled(PlatformLogType::InitStart) => {
                let mut message = "INIT_START".to_string();
                if let Some(v) = runtime_version {
                    message.push_str(&format!(" Runtime Version: {}", v));
                }
                if let Some(arn) = runtime_version_arn {
                    message.push_str(&format!(" Runtime Version ARN: {}", arn));
                }
                Some(PlatformLog {
                    message,
                    request_id: None,
                    severity: SeverityNumber::Info,
                })
            }
            LambdaTelemetryRecord::PlatformInitRuntimeDone {
                status, error_type, ..
            } if self.enabled(PlatformLogType::InitRuntimeDone) => {
                let mut message = format!("INIT_RUNTIME_DONE Status: {}", wire_name(status));
                if let Some(error_type) = error_type {
                    message.push_str(&format!(" Error Type: {}", error_type));
                }
                Some(PlatformLog {
                    message,
                    request_id: None,
                    severity: status_severity(status),
                })
            }
            LambdaTelemetryRecord::PlatformInitReport {
                initialization_type,
                phase,
                metrics,
                ..
            } if self.enabled(PlatformLogType::InitReport) => {
                let status = init_report_status.and_then(|s| s.status.as_deref());
                let error_type = init_report_status.and_then(|s| s.error_type.as_deref());
                let mut message = format!(
                    "INIT_REPORT Initialization Type: {} Phase: {}",
                    wire_name(initialization_type),
                    wire_name(phase)
                );
                if let Some(status) = status {
                    message.push_str(&format!(" Status: {}", status));
                }
                message.push_str(&format!(" Duration: {:.2} ms", metrics.duration_ms));
                if let Some(error_type) = error_type {
                    message.push_str(&format!(" Error Type: {}", error_type));
                }
                Some(PlatformLog {
                    message,
                    request_id: None,
                    severity: match status {
                        None | Some("success") => SeverityNumber::Info,
                        Some(_) => SeverityNumber::Warn,
                    },
                })
            }
            LambdaTelemetryRecord::PlatformLogsDropped {
                reason,
                dropped_records,
                dropped_bytes,
            } if self.enabled(PlatformLogType::LogsDropped) => Some(PlatformLog {
                message: format!(
                    "LOGS_DROPPED DroppedRecords: {} DroppedBytes: {} Reason: {}",
                    dropped_records, dropped_bytes, reason
                ),
                request_id: None,
                severity: SeverityNumber::Warn,
            }),
            _ => None,
        }
    }
}

fn with_version(mut message: String, version: &Option<String>) -> String {
    if let Some(v) = version {
        message.push_str(&format!(" Version: {}", v));
    }
    message
}

// CloudWatch leaves the status out of a successful REPORT
fn push_status(message: &mut String, status: &Status, error_type: &Option<String>) {
    if *status == Status::Success {
        return;
    }
    message.push_str(&format!(" Status: {}", wire_name(status)));
    if let Some(error_type) = error_type {
        message.push_str(&format!(" Error Type: {}", error_type));
    }
}

fn status_severity(status: &Status) -> SeverityNumber {
    match status {
        Status::Success => SeverityNumber::Info,
        _ => SeverityNumber::Warn,
    }
}

// The name the Telemetry API itself uses, such as `on-demand` or `timeout`
fn wire_name<T: Serialize>(value: &T) -> String {
    match serde_json::to_value(value) {
        Ok(serde_json::Value::String(s)) => s,
        _ => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lambda_extension::LambdaTelemetry;

    fn record(json: &str) -> LambdaTelemetryRecord<serde_json::Value> {
        serde_json::from_str::<LambdaTelemetry<serde_json::Value>>(json)
            .unwrap()
            .record
    }

    fn all() -> PlatformLogs {
        PlatformLogs::new(&[PlatformLogType::All])
    }

    const REPORT: &str = r#"{"time":"2022-10-21T14:05:05.766Z","type":"platform.report","record":{"requestId":"459921b5-681c-4a96-beb0-81e0aa586026","status":"success","metrics":{"durationMs":2599.4,"billedDurationMs":2600,"memorySizeMB":128,"maxMemoryUsedMB":94,"initDurationMs":549.04}}}"#;

    #[test]
    fn test_nothing_by_default() {
        assert_eq!(None, PlatformLogs::default().to_log(&record(REPORT), None));
        assert_eq!(None, PlatformLogs::new(&[]).to_log(&record(REPORT), None));
    }

    #[test]
    fn test_parse_empty_selects_none() {
        for value in ["", " ", ",", " , "] {
            assert_eq!(
                None,
                parse_platform_logs(value)
                    .unwrap()
                    .to_log(&record(REPORT), None)
            );
        }
    }

    #[test]
    fn test_parse_ignores_case_and_spaces() {
        let logs = parse_platform_logs(" Init-Report , REPORT,").unwrap();
        assert!(logs.enabled(PlatformLogType::Report));
        assert!(logs.enabled(PlatformLogType::InitReport));
        assert!(!logs.enabled(PlatformLogType::Start));
    }

    #[test]
    fn test_parse_unknown_type() {
        let err = parse_platform_logs("report,bogus").unwrap_err();
        assert!(err.contains("'bogus'"), "{}", err);
        assert!(err.contains("init-runtime-done"), "{}", err);
    }

    #[test]
    fn test_only_selected_types() {
        let logs = PlatformLogs::new(&[PlatformLogType::InitReport]);
        assert_eq!(None, logs.to_log(&record(REPORT), None));
    }

    #[test]
    fn test_report() {
        let log = all().to_log(&record(REPORT), None).unwrap();
        assert_eq!(
            "REPORT RequestId: 459921b5-681c-4a96-beb0-81e0aa586026 Duration: 2599.40 ms Billed Duration: 2600 ms Memory Size: 128 MB Max Memory Used: 94 MB Init Duration: 549.04 ms",
            log.message
        );
        assert_eq!(
            Some("459921b5-681c-4a96-beb0-81e0aa586026".to_string()),
            log.request_id
        );
        assert_eq!(SeverityNumber::Info, log.severity);
    }

    #[test]
    fn test_report_timeout() {
        let json = r#"{"time":"2022-10-21T14:05:05.766Z","type":"platform.report","record":{"requestId":"abc","status":"timeout","errorType":"Sandbox.Timedout","metrics":{"durationMs":3000.0,"billedDurationMs":3000,"memorySizeMB":128,"maxMemoryUsedMB":94}}}"#;
        let log = all().to_log(&record(json), None).unwrap();
        assert_eq!(
            "REPORT RequestId: abc Duration: 3000.00 ms Billed Duration: 3000 ms Memory Size: 128 MB Max Memory Used: 94 MB Status: timeout Error Type: Sandbox.Timedout",
            log.message
        );
        assert_eq!(SeverityNumber::Warn, log.severity);
    }

    #[test]
    fn test_start_and_end() {
        let start = r#"{"time":"2022-10-21T14:05:03.165Z","type":"platform.start","record":{"requestId":"abc","version":"$LATEST"}}"#;
        let end = r#"{"time":"2022-10-21T14:05:05.764Z","type":"platform.runtimeDone","record":{"requestId":"abc","status":"success"}}"#;
        let logs = PlatformLogs::new(&[PlatformLogType::Start, PlatformLogType::End]);
        assert_eq!(
            "START RequestId: abc Version: $LATEST",
            logs.to_log(&record(start), None).unwrap().message
        );
        assert_eq!(
            "END RequestId: abc",
            logs.to_log(&record(end), None).unwrap().message
        );
    }

    #[test]
    fn test_init_records() {
        let start = r#"{"time":"2022-10-19T13:52:15.636Z","type":"platform.initStart","record":{"initializationType":"on-demand","phase":"init","runtimeVersion":"nodejs:24.v1"}}"#;
        let done = r#"{"time":"2022-10-19T13:52:16.136Z","type":"platform.initRuntimeDone","record":{"initializationType":"on-demand","phase":"init","status":"error","errorType":"Runtime.ImportModuleError"}}"#;
        let report = r#"{"time":"2022-10-19T13:52:16.136Z","type":"platform.initReport","record":{"initializationType":"on-demand","phase":"init","metrics":{"durationMs":500.12}}}"#;

        assert_eq!(
            "INIT_START Runtime Version: nodejs:24.v1",
            all().to_log(&record(start), None).unwrap().message
        );

        let done_log = all().to_log(&record(done), None).unwrap();
        assert_eq!(
            "INIT_RUNTIME_DONE Status: error Error Type: Runtime.ImportModuleError",
            done_log.message
        );
        assert_eq!(SeverityNumber::Warn, done_log.severity);

        let report_log = all().to_log(&record(report), None).unwrap();
        assert_eq!(
            "INIT_REPORT Initialization Type: on-demand Phase: init Duration: 500.12 ms",
            report_log.message
        );
        assert_eq!(None, report_log.request_id);
    }

    #[test]
    fn test_init_report_status() {
        let batch = r#"[
            {"time":"2022-10-19T13:52:16.000Z","type":"function","record":"hello"},
            {"time":"2022-10-19T13:52:26.136Z","type":"platform.initReport","record":{"initializationType":"on-demand","phase":"init","status":"timeout","errorType":"Sandbox.Timedout","metrics":{"durationMs":10000.5}}}
        ]"#;
        let statuses = init_report_statuses(batch.as_bytes());
        assert_eq!(2, statuses.len());
        assert_eq!(None, statuses[0]);

        let json = r#"{"time":"2022-10-19T13:52:26.136Z","type":"platform.initReport","record":{"initializationType":"on-demand","phase":"init","status":"timeout","errorType":"Sandbox.Timedout","metrics":{"durationMs":10000.5}}}"#;
        let log = all().to_log(&record(json), statuses[1].as_ref()).unwrap();
        assert_eq!(
            "INIT_REPORT Initialization Type: on-demand Phase: init Status: timeout Duration: 10000.50 ms Error Type: Sandbox.Timedout",
            log.message
        );
        assert_eq!(SeverityNumber::Warn, log.severity);

        let success = InitReportStatus {
            status: Some("success".to_string()),
            error_type: None,
        };
        let log = all().to_log(&record(json), Some(&success)).unwrap();
        assert_eq!(
            "INIT_REPORT Initialization Type: on-demand Phase: init Status: success Duration: 10000.50 ms",
            log.message
        );
        assert_eq!(SeverityNumber::Info, log.severity);
    }

    #[test]
    fn test_logs_dropped() {
        let json = r#"{"time":"2022-10-19T13:52:16.136Z","type":"platform.logsDropped","record":{"reason":"Consumer seems to have fallen behind","droppedRecords":12,"droppedBytes":3456}}"#;
        let log = all().to_log(&record(json), None).unwrap();
        assert_eq!(
            "LOGS_DROPPED DroppedRecords: 12 DroppedBytes: 3456 Reason: Consumer seems to have fallen behind",
            log.message
        );
        assert_eq!(SeverityNumber::Warn, log.severity);
    }

    #[test]
    fn test_other_platform_records_ignored() {
        let json = r#"{"time":"2022-10-19T13:52:16.136Z","type":"platform.extension","record":{"name":"my-extension","state":"Ready","events":["SHUTDOWN","INVOKE"]}}"#;
        assert_eq!(None, all().to_log(&record(json), None));
    }
}
