use std::{
    rc::Rc,
    sync::{mpsc::Receiver, Arc},
    time::{Duration, Instant},
};

use cc_pipe::{
    cache_updater::CacheUpdater, manager::Manager, messages::Message,
    sharding_controller::ShardingController,
};
use log::{debug, warn};
use rpki::{
    resources::{MaxLenPrefix, Prefix},
    rtr::{
        payload::RouteOrigin,
        server::NotifySender,
    },
};

use crate::{
    payload::{PayloadDelta, PayloadInfo, PayloadSnapshot, SharedHistory},
    slurm::ExceptionInfo,
};

pub fn listen_pipeline_command(
    receiver: Receiver<Message>,
    mut manager: Manager,
    history_cc_pipe: SharedHistory,
    mut notify_cc_pipe: NotifySender,
) {
    let vur_cache_updater = CacheUpdater::new(10);
    let mut sharding_controller = ShardingController::new(vur_cache_updater);
    let mut cluster_cache = vec![];
    let mut update_cache_duration = Duration::from_secs(0);
    for message in receiver {
        match message {
            Message::ValidationRunStart => {
                manager.init();
                update_cache_duration = Duration::from_secs(0);
                let serial = sharding_controller.validation_run_start();
                if let Some(serial) = serial {
                    let mut history = history_cc_pipe.write();
                    history.pop_until(serial.into());
                    drop(history);
                }
            }
            Message::RCRPKIObjectsValidated((rc_name, validated_objs)) => {
                manager.rc_rpki_objects_validated(Rc::new(rc_name.to_string()), validated_objs);
                let vur_nodes = manager.drain_free_vurs();
                cluster_cache.extend(vur_nodes);
            }
            
            Message::RPKIObjectsValidated(rpki_objects) => {
                manager.rpki_objects_validated(rpki_objects);
            }
        }
        
        
        let start_time = Instant::now();
        if cluster_cache.len() > 0 {
            if let Some((serial, vrp_delta)) =
                sharding_controller.try_to_update_cache(&mut cluster_cache)
            {
                warn!("received vrp_delta, len: {}", vrp_delta.len());
                let start_update_time = Instant::now();
                let mut delta = PayloadDelta::empty(serial.0.into());
                for (vrp, action) in vrp_delta {
                    let (prefix, max_len, asn) = vrp.to_inner();
                    let prefix = Prefix::new(prefix.addr(), prefix.prefix_len()).unwrap();
                    let maxlen_prefix = MaxLenPrefix::new(prefix, Some(max_len)).unwrap();
                    let route_origin = RouteOrigin::new(maxlen_prefix, asn.into());
                    let action = match action {
                        cc_pipe::conflict_graph::Action::Announce => {
                            rpki::rtr::Action::Announce
                        }
                        cc_pipe::conflict_graph::Action::Withdraw => {
                            rpki::rtr::Action::Withdraw
                        }
                    };
                    delta.origins.push((route_origin, action));
                }
                let exception = ExceptionInfo {
                    path: None,
                    comment: None,
                };
                let info = PayloadInfo::from(Arc::new(exception));
                let origins: Vec<(RouteOrigin, PayloadInfo)> = sharding_controller
                    .snapshot_iter()
                    .map(|x| {
                        let (prefix, max_len, asn) = x.to_inner();
                        let prefix = Prefix::new(prefix.addr(), prefix.prefix_len()).unwrap();
                        let maxlen_prefix = MaxLenPrefix::new(prefix, Some(max_len)).unwrap();
                        let route_origin = RouteOrigin::new(maxlen_prefix, asn.into());
                        (route_origin, info.clone())
                    })
                    .collect();
                let router_keys = vec![];
                let aspa = vec![];
                let snapshot = PayloadSnapshot::new(
                    origins.into_iter(),
                    router_keys.into_iter(),
                    aspa.into_iter(),
                    None,
                );

                let mut history = history_cc_pipe.write();
                history.push_delta_anyway(delta);
                history.current = Some(snapshot.into());

                sharding_controller.cache_updated();
                notify_cc_pipe.notify();
                drop(history);
                debug!(
                    "cache updated, update_cache_duration: {} at timepoint: {}",
                    start_update_time.elapsed().as_secs_f64(),
                    chrono::Utc::now().format("%Y-%m-%d %H:%M:%S %Z")
                );
            }
        }
        update_cache_duration += start_time.elapsed();
    }
}
