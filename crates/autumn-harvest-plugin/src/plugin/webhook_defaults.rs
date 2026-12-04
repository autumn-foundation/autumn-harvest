//! Run defaults of a webhook-delivery start.

/// The run values of a webhook-delivery start.
#[cfg(feature = "webhooks")]
#[derive(Debug, Default)]
pub(super) struct WebhookRunDefaults {
    pub(super) owner: Option<&'static str>,
    pub(super) runbook_url: Option<&'static str>,
    pub(super) severity: Option<&'static str>,
    pub(super) execution_timeout: Option<autumn_harvest::jiff::SignedDuration>,
    pub(super) chain_execution_timeout: Option<autumn_harvest::jiff::SignedDuration>,
    pub(super) sla: Option<autumn_harvest::jiff::SignedDuration>,
    pub(super) retry_policy: Option<autumn_harvest::policy::RetryPolicy>,
}

/// Resolve the run values of the `webhook_delivery` type.
///
/// An operator override wins over the declared timeout, chain cap and SLA.
/// The start then applies the fleet ceilings and clamps the SLA to the
/// timeout. With no registry or no registered type, every value is `None`.
#[cfg(feature = "webhooks")]
pub(super) fn webhook_run_defaults(
    registry: Option<&autumn_harvest::worker::HandlerRegistry>,
) -> WebhookRunDefaults {
    let to_signed =
        |d: Option<std::time::Duration>| d.and_then(autumn_harvest::time::from_std_bounded);
    registry
        .and_then(|registry| {
            registry.workflows.get("webhook_delivery").map(|wf| {
                let (execution_timeout, sla) =
                    registry.apply_run_defaults(wf.name, wf.execution_timeout, wf.sla);
                WebhookRunDefaults {
                    owner: wf.owner,
                    runbook_url: wf.runbook_url,
                    severity: wf.severity,
                    execution_timeout: to_signed(execution_timeout),
                    chain_execution_timeout: to_signed(registry.chain_execution_timeout(wf.name)),
                    sla: to_signed(sla),
                    retry_policy: wf.retry_policy.clone(),
                }
            })
        })
        .unwrap_or_default()
}

#[cfg(all(test, feature = "webhooks"))]
mod webhook_run_defaults_tests {
    use super::webhook_run_defaults;
    use autumn_harvest::run_defaults::RunDefaultFields;
    use autumn_harvest::worker::HandlerRegistry;
    use std::time::Duration;

    fn registry() -> HandlerRegistry {
        let mut info = crate::webhook::__autumn_workflow_info_webhook_delivery();
        info.execution_timeout = Some(Duration::from_hours(1));
        info.chain_execution_timeout = Some(Duration::from_hours(2));
        info.sla = Some(Duration::from_hours(3));
        HandlerRegistry::new(vec![info], vec![])
    }

    const fn minutes(n: i64) -> Option<autumn_harvest::jiff::SignedDuration> {
        autumn_harvest::jiff::SignedDuration::try_from_mins(n)
    }

    /// With no override, the start takes the declared timeout and SLA.
    #[test]
    fn a_delivery_start_takes_the_declared_timeout() {
        let got = webhook_run_defaults(Some(&registry()));
        assert_eq!(got.execution_timeout, minutes(60));
        assert_eq!(got.chain_execution_timeout, minutes(120));
        assert_eq!(got.sla, minutes(180));
    }

    /// An operator override wins over the declared timeout and chain cap.
    #[test]
    fn a_delivery_start_takes_the_timeout_override() {
        let registry = registry();
        registry.run_defaults().write_through(
            "webhook_delivery",
            RunDefaultFields {
                execution_timeout: Some(Duration::from_mins(10)),
                chain_execution_timeout: Some(Duration::from_mins(30)),
                ..RunDefaultFields::default()
            },
        );
        let got = webhook_run_defaults(Some(&registry));
        assert_eq!(got.execution_timeout, minutes(10));
        assert_eq!(got.chain_execution_timeout, minutes(30));
        assert_eq!(got.sla, minutes(180), "the start clamps the SLA later");
    }

    /// With no registry, no value applies.
    #[test]
    fn a_delivery_start_with_no_registry_takes_no_timeout() {
        let got = webhook_run_defaults(None);
        assert!(got.execution_timeout.is_none());
        assert!(got.chain_execution_timeout.is_none());
        assert!(got.sla.is_none());
    }
}
