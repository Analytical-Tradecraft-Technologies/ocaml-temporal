//! #1473: graceful long polls retain reservations after the workflow lane ends.
//! Exercise a real Core worker and the bridge drain with an in-memory server.
//! Poll responses arrive after Core's five-second finalizer safety window, so
//! entering that finalizer before the reservations drain used to panic.

use super::*;
use prost::Message;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;
use temporalio_client::callback_based::{CallbackBasedGrpcService, GrpcSuccessResponse};
use temporalio_common::protos::temporal::api::{
    namespace::v1::{NamespaceInfo, namespace_info::Capabilities},
    workflowservice::v1::DescribeNamespaceResponse,
};

/// Longer than Core's five-second permit safety check, shorter than our drain.
const POLL_RELEASE_DELAY: Duration = Duration::from_secs(6);

/// Runs one idle live worker, with or without remote activities, through the
/// production slot observer and the same bounded drain/finalizer as the ABI.
fn shutdown_with_delayed_polls(activities: bool) {
    let options = RuntimeOptions::builder().build().expect("runtime options");
    let core = CoreRuntime::new(options, TokioRuntimeBuilder::default()).expect("Core runtime");
    let (shutdown, mut shutdown_rx) = tokio::sync::watch::channel(false);
    let polls = Arc::new(AtomicUsize::new(0));
    let observed = polls.clone();
    let service = CallbackBasedGrpcService {
        callback: Arc::new(move |request| {
            let shutdown = shutdown.clone();
            let mut stopped = shutdown.subscribe();
            let polls = observed.clone();
            Box::pin(async move {
                let proto = match request.rpc.as_str() {
                    "DescribeNamespace" => DescribeNamespaceResponse {
                        namespace_info: Some(NamespaceInfo {
                            capabilities: Some(Capabilities {
                                worker_poll_complete_on_shutdown: true,
                                ..Default::default()
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                    "PollWorkflowTaskQueue" | "PollActivityTaskQueue" => {
                        polls.fetch_add(1, Ordering::Release);
                        stopped
                            .wait_for(|stopped| *stopped)
                            .await
                            .expect("server shutdown signal");
                        tokio::time::sleep(POLL_RELEASE_DELAY).await;
                        Vec::new()
                    }
                    "ShutdownWorker" => {
                        shutdown.send_replace(true);
                        Vec::new()
                    }
                    _ => Vec::new(),
                };
                Ok(GrpcSuccessResponse {
                    headers: Default::default(),
                    proto,
                })
            })
        }),
    };
    let options = temporalio_client::ConnectionOptions::new(
        temporalio_sdk_core::Url::parse("http://localhost:7233").unwrap(),
    )
    .identity("graceful-poll-shutdown".to_owned())
    .service_override(service)
    .dns_load_balancing(None)
    .build();
    let handle = core.tokio_handle();
    let connection = handle
        .block_on(Connection::connect(options))
        .expect("callback connection");
    let document = format!(
        r#"{{
        "namespace":"graceful-poll-shutdown", "task_queue":"graceful-poll-shutdown",
        "build_id":"test", "versioning":{{"kind":"none"}},
        "max_cached_workflows":10, "max_outstanding_workflow_tasks":10,
        "max_concurrent_workflow_task_polls":2, "graceful_shutdown_timeout_ms":1000,
        "task_types":{{"workflows":true,"activities":{activities}}}
    }}"#
    );
    let input: WorkerConfigInput = serde_json::from_str(&document).expect("worker document");
    let mut config = input
        .into_core()
        .unwrap_or_else(|error| panic!("{}", error.message));
    let slots = crate::worker_slots::WorkerSlots::install(&mut config);
    let worker = {
        let _guard = handle.enter();
        temporalio_sdk_core::init_worker(&core, config, connection).expect("worker")
    };
    handle
        .block_on(worker.validate())
        .expect("worker validation");
    assert!(worker.get_namespace_capabilities().graceful_poll_shutdown());
    let mut lanes = PollLanes::start_with_slots(worker, &handle, slots);
    let deadline = Instant::now() + Duration::from_secs(10);
    while polls.load(Ordering::Acquire) < if activities { 3 } else { 2 } {
        assert!(
            Instant::now() < deadline,
            "polls must start before shutdown"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let started = Instant::now();
    handle.block_on(async {
        lanes.initiate_shutdown();
        lanes
            .drain_and_join_for_shutdown(Duration::from_secs(15))
            .await
            .expect("drain");
        assert!(matches!(
            lanes.finalize_bounded(Duration::from_secs(10)).await,
            crate::worker_bridge::BoundedFinalize::Finalized
        ));
        assert!(*shutdown_rx.borrow_and_update(), "ShutdownWorker was sent");
        assert!(
            started.elapsed() >= POLL_RELEASE_DELAY,
            "background poll reservations must drain"
        );
    });
    assert!(started.elapsed() < Duration::from_secs(15));
}

/// Both a workflow-only worker and a mixed worker must release cleanly even
/// when the server's graceful poll responses arrive after the language lane.
#[test]
fn graceful_poll_reservations_drain_before_core_finalization() {
    shutdown_with_delayed_polls(false);
    shutdown_with_delayed_polls(true);
}
