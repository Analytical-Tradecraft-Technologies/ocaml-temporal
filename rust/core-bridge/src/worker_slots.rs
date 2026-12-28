//! Fixed Core slot suppliers retained until background polls have released them.
//!
//! Core 8fe478ee can finish its workflow stream before its graceful long polls
//! finish. Its finalizer then waits only five seconds for their permits. Keep
//! the existing fixed capacities, but observe their release within the bridge's
//! bounded shutdown drain before entering that finalizer (#1473).

use std::{sync::Arc, time::Duration};
use temporalio_sdk_core::{TunerHolder, WorkerConfig, WorkerTuner};

/// The same fixed suppliers used by Core, with their original capacities.
/// Holding this observer retains no worker, client, poll task, or permit.
pub(crate) struct WorkerSlots {
    tuner: Arc<TunerHolder>,
    capacities: [usize; 4],
}

impl WorkerSlots {
    /// Replaces Core's implicit fixed tuner with an equivalent explicit tuner.
    /// Called only on validated bridge configurations, before Core construction.
    /// Removing the mutually exclusive scalar fields preserves Core's contract.
    pub(crate) fn install(config: &mut WorkerConfig) -> Arc<Self> {
        let capacities = [
            config.max_outstanding_workflow_tasks.take().unwrap_or(100),
            config.max_outstanding_activities.take().unwrap_or(100),
            config
                .max_outstanding_local_activities
                .take()
                .unwrap_or(100),
            config.max_outstanding_nexus_tasks.take().unwrap_or(100),
        ];
        let tuner = Arc::new(TunerHolder::fixed_size(
            capacities[0],
            capacities[1],
            capacities[2],
            capacities[3],
        ));
        config.tuner = Some(tuner.clone());
        Arc::new(Self { tuner, capacities })
    }

    /// Original workflow capacity, also used to size the completion window.
    pub(crate) fn workflow_capacity(&self) -> usize {
        self.capacities[0]
    }

    /// Waits for workflow and remote-activity permits held by background
    /// long polls, to return. Call only after initiating shutdown and draining
    /// both language poll lanes. The caller supplies the existing drain bound;
    /// this neither suppresses Core failures nor extends that bound.
    /// Local activities retain an idle reservation until Core's finalizer
    /// drops their input stream, so they must not be awaited here.
    pub(crate) async fn drained(&self) {
        loop {
            let available = [
                self.tuner.workflow_task_slot_supplier().available_slots(),
                self.tuner.activity_task_slot_supplier().available_slots(),
            ];
            if available
                .into_iter()
                .zip(self.capacities[..2].iter().copied())
                .all(|(available, capacity)| available == Some(capacity))
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}
