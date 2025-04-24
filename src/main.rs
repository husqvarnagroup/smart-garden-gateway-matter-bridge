/*
 *
 *    Copyright (c) 2020-2022 Project CHIP Authors
 *
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License.
 */

#![warn(clippy::pedantic)]

mod bnw;
mod data_model;
mod dev_att;

use crate::bnw::{
    device_info::{DeviceId, DeviceInfoError},
    lwm2mserver_consumer::{BnwConsumer, Lwm2mserverConsumer},
};
use crate::data_model::{
    cluster_bridged_device_basic_information,
    cluster_bridged_device_basic_information::{CLUSTER as BRIDGE_CLUSTER, OwnedBasicInfoConfig},
    device_types::{DEV_TYPE_AGGREGATOR_NODE, DEV_TYPE_BRIDGED_NODE},
    dynamic_async_handler::DynamicAsyncMapHandler,
    dynamic_async_node::DynamicAsyncNode,
};
use embassy_sync::blocking_mutex::raw::NoopRawMutex;
use log::info;
use rs_matter::core::{BasicCommData, MATTER_PORT, Matter};
use rs_matter::data_model::cluster_basic_information::BasicInfoConfig;
use rs_matter::data_model::cluster_on_off;
use rs_matter::data_model::core::IMBuffer;
use rs_matter::data_model::device_types::DEV_TYPE_ON_OFF_LIGHT;
use rs_matter::data_model::objects::{Dataver, Endpoint, EndptId, HandlerCompat};
use rs_matter::data_model::root_endpoint;
use rs_matter::data_model::subscriptions::Subscriptions;
use rs_matter::data_model::system_model::descriptor;
use rs_matter::data_model::system_model::descriptor::PartsMatcher;
use rs_matter::mdns::MdnsService;
use rs_matter::pairing::DiscoveryCapabilities;
use rs_matter::persist::Psm;
use rs_matter::respond::DefaultResponder;
use rs_matter::transport::core::MATTER_SOCKET_BIND_ADDR;
use rs_matter::utils::storage::pooled::PooledBuffers;
use std::collections::{HashMap, HashSet};
use std::net::UdpSocket;
use std::rc::Rc;
use tokio::select;
use tokio_util::sync::CancellationToken;

const NUM_SUBSCRIPTIONS: usize = 20;
const NUM_HANDLERS: usize = 20;
const NUM_BUSY_HANDLERS: usize = 20;

static DEV_DET: BasicInfoConfig = BasicInfoConfig {
    vid: 0xFFF1,
    pid: 0x8001,
    hw_ver: 0,
    sw_ver: 0,
    sw_ver_str: "0",
    serial_no: "0",
    device_name: "Gateway",
    product_name: "Gardena smart Gateway",
    vendor_name: "Gardena",
};

static DEV_COMM: BasicCommData = BasicCommData {
    password: 20_202_021,
    discriminator: 3840,
};

static DEV_ATT: dev_att::HardCodedDevAtt = dev_att::HardCodedDevAtt::new();

#[derive(thiserror::Error, Debug)]
pub enum AddDeviceError {
    #[error("Device not found")]
    DeviceNotFound,
    #[error("Incomplete device info, missing {0} object")]
    IncompleteDeviceInfo(&'static str),
    #[error(transparent)]
    DeviceInfo(#[from] DeviceInfoError),
    #[error("unknown error")]
    Unknown, // XXX remove as soon as `node.add()` and `handler.add()` return proper errors
}

impl From<()> for AddDeviceError {
    // XXX remove as soon as `node.add()` and `handler.add()` return proper errors
    fn from((): ()) -> Self {
        Self::Unknown
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let local = tokio::task::LocalSet::new();
    local.run_until(run()).await
}

#[allow(clippy::too_many_lines)]
async fn run() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::init_from_env(
        env_logger::Env::default().filter_or(env_logger::DEFAULT_FILTER_ENV, "info"),
    );

    // NOTE: leak is not so dramatic here
    let matter = Box::leak(Box::new(Matter::new(
        &DEV_DET,
        DEV_COMM,
        &DEV_ATT,
        // NOTE:
        // For `no_std` environments, provide your own epoch and rand functions here
        MdnsService::Builtin,
        rs_matter::utils::epoch::sys_epoch,
        rs_matter::utils::rand::sys_rand,
        MATTER_PORT,
    )));

    matter.initialize_transport_buffers()?;

    info!("Matter initialized");

    // NOTE: leak is not so dramatic here
    let buffers = Box::leak(Box::new(PooledBuffers::<10, NoopRawMutex, IMBuffer>::new(
        0,
    )));

    info!("IM buffers initialized");

    // Root endpoint
    let mut root_node = DynamicAsyncNode::new(vec![root_endpoint::endpoint(
        0,
        root_endpoint::OperNwType::Ethernet,
    )]);

    // Assemble our Data Model handler
    let root_handler = Rc::new(HandlerCompat(root_endpoint::eth_handler(0, matter.rand())));
    let handler = DynamicAsyncMapHandler::new(root_handler);

    // Aggregator at endpoint 1
    let ep_aggregator = Endpoint {
        id: 1,
        device_types: &[DEV_TYPE_AGGREGATOR_NODE],
        clusters: &[descriptor::CLUSTER],
    };
    let handler_aggregator = Rc::new(HandlerCompat(
        descriptor::DescriptorCluster::new_aggregator(Dataver::new_rand(matter.rand())),
    ));
    handler
        .add(ep_aggregator.id, descriptor::ID, handler_aggregator)
        .unwrap(); // XXX better error
    root_node.add(ep_aggregator).await.unwrap(); // XXX better error

    // NOTE: leak is not so dramatic here
    let subscriptions = Box::leak(Box::new(Subscriptions::<NUM_SUBSCRIPTIONS>::new()));

    // Create a responder capable of handling up to NUM_SUBSCRIPTIONS subscriptions
    // All other subscription requests will be turned down with "resource exhausted"
    // NOTE: leak is not so dramatic here
    let responder = Box::leak(Box::new(DefaultResponder::new(
        matter,
        buffers,
        &*subscriptions,
        (root_node.clone(), handler.clone()),
    )));

    // Run the responder with up to NUM_RESPONDERS handlers (i.e. 4 exchanges can be handled simultaneously)
    // Clients trying to open more exchanges than the ones currently running will get "I'm busy, please try again later"
    tokio::task::spawn_local(responder.run::<NUM_HANDLERS, NUM_BUSY_HANDLERS>());

    // NOTE:
    // When using a custom UDP stack (e.g. for `no_std` environments), replace with a UDP socket bind for your custom UDP stack
    // The returned socket should be splittable into two halves, where each half implements `UdpSend` and `UdpReceive` respectively
    // NOTE: leak is not so dramatic here
    let socket = Box::leak(Box::new(async_io::Async::<UdpSocket>::bind(
        MATTER_SOCKET_BIND_ADDR,
    )?));

    // Run the Matter transport
    tokio::task::spawn_local(matter.run(&*socket, &*socket, DiscoveryCapabilities::IP));

    // NOTE:
    // Replace with your own persister for e.g. `no_std` environments
    // NOTE: leak is not so dramatic here
    let psm = Box::leak(Box::new(Psm::<4096>::new()));

    let dir = std::env::temp_dir().join("rs-matter");

    psm.load(&dir, matter)?;

    // Run the persister
    tokio::task::spawn_local(psm.run(dir, matter));

    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let (lwm2mserver_consumer, lwm2mserver_consumer_task) =
        Lwm2mserverConsumer::<BnwConsumer>::new(move |e| {
            Box::pin({
                let tx = tx.clone();
                async move { tx.send(e).await.unwrap() }
            })
        })
        .await?;
    tokio::task::spawn_local(lwm2mserver_consumer_task);

    let mut device_task_handlers = HashMap::new();
    let mut base_id = 2;

    // add initial devices
    for device_id in lwm2mserver_consumer.get_cached_device_ids() {
        add_device(
            &lwm2mserver_consumer,
            matter,
            handler.clone(),
            &mut root_node,
            subscriptions,
            &mut base_id,
            &device_id,
            &mut device_task_handlers,
        )
        .await?;
    }

    let lwm2mserver_consumer_clone = lwm2mserver_consumer.clone();

    tokio::task::spawn_local(async move {
        loop {
            tokio::time::sleep(tokio::time::Duration::from_secs(10)).await;
            log::debug!(
                "Known devices: {:?}",
                lwm2mserver_consumer_clone.get_cached_device_ids()
            );
        }
    });

    loop {
        match rx.recv().await {
            Some(bnw::lwm2mserver_consumer::Lwm2mserverConsumerEvent::DeviceIncluded(
                device_id,
            )) => {
                add_device(
                    &lwm2mserver_consumer,
                    matter,
                    handler.clone(),
                    &mut root_node,
                    subscriptions,
                    &mut base_id,
                    &device_id,
                    &mut device_task_handlers,
                )
                .await?;
            }
            Some(bnw::lwm2mserver_consumer::Lwm2mserverConsumerEvent::DeviceExcluded(
                device_id,
            )) => {
                remove_device(
                    handler.clone(),
                    &mut root_node,
                    subscriptions,
                    device_id,
                    &mut device_task_handlers,
                )
                .await?;
            }
            None => {
                log::error!("Channel closed");
                break;
            }
        }
    }

    Err("Exiting".into())
}

#[derive(Debug)]
struct ComposedPartsMatcher {
    parts: HashSet<EndptId>,
}

impl<const N: usize> From<[EndptId; N]> for ComposedPartsMatcher {
    fn from(arr: [EndptId; N]) -> Self {
        Self {
            parts: HashSet::from(arr),
        }
    }
}

impl FromIterator<EndptId> for ComposedPartsMatcher {
    fn from_iter<T: IntoIterator<Item = EndptId>>(iter: T) -> Self {
        Self {
            parts: HashSet::from_iter(iter),
        }
    }
}

impl PartsMatcher for ComposedPartsMatcher {
    fn describe(&self, _: EndptId, endpoint: EndptId) -> bool {
        self.parts.contains(&endpoint)
    }
}

struct Device {
    base_id: EndptId,
    num_devices: EndptId,
    cancellation_token: CancellationToken,
}

// TODO fix too many arguments
#[allow(clippy::too_many_arguments)]
async fn add_device<const N: usize>(
    lwm2mserver_consumer: &Lwm2mserverConsumer<BnwConsumer>,
    matter: &Matter<'static>,
    handler: DynamicAsyncMapHandler,
    node: &mut DynamicAsyncNode<'_>,
    subscriptions: &'static Subscriptions<N>,
    base_id: &mut EndptId,
    device_id: &DeviceId,
    device_task_handlers: &mut HashMap<DeviceId, Device>,
) -> Result<(), AddDeviceError> {
    const NUM_DEVICES: EndptId = 6; // TODO, dynamic

    let Some(device_info) = lwm2mserver_consumer.get_device_info(device_id).await? else {
        log::warn!("Device {device_id} not found after receiving included event");
        return Err(AddDeviceError::DeviceNotFound);
    };

    let Some(device_info_device) = device_info.device else {
        return Err(AddDeviceError::IncompleteDeviceInfo("device"));
    };

    let Some(device_info_sg_common) = device_info.sg_common else {
        return Err(AddDeviceError::IncompleteDeviceInfo("sg_common"));
    };

    info!("Adding device {}", device_id);

    // TODO, watch out for overflow
    let part_ids = (*base_id + 1)..=(*base_id + NUM_DEVICES);

    // Composed device at endpoint 2
    let ep_composed = Endpoint {
        id: *base_id,
        device_types: &[DEV_TYPE_BRIDGED_NODE],
        clusters: &[descriptor::CLUSTER, BRIDGE_CLUSTER],
    };

    let parts_matcher = part_ids.clone().collect::<ComposedPartsMatcher>();
    let parts_matcher = Box::leak(Box::new(parts_matcher)); // TODO XXX no leak
    let handler_descriptor = Rc::new(HandlerCompat(descriptor::DescriptorCluster::new_matching(
        Dataver::new_rand(matter.rand()),
        parts_matcher,
    )));
    handler.add(ep_composed.id, descriptor::ID, handler_descriptor)?; // XXX better error

    let bridged_info = OwnedBasicInfoConfig {
        sw_ver_str: device_info_device.software_version,
        serial_no: device_info_device.serial_number,
        vendor_name: device_info_device.manufacturer,
        product_name: device_info_device.device_type,
        ..Default::default()
    };
    let info_cluster =
        cluster_bridged_device_basic_information::BridgedDeviceBasicInfoCluster::new_with_info(
            Dataver::new_rand(matter.rand()),
            bridged_info,
        );
    // Device name; up to 32 characters
    info_cluster.set_name(device_info_sg_common.name.as_str());
    let handler_bridged = Rc::new(HandlerCompat(info_cluster));
    handler.add(
        ep_composed.id,
        cluster_bridged_device_basic_information::ID,
        handler_bridged,
    )?; // XXX better error

    node.add(ep_composed).await?; // XXX better error

    // Add devices
    let mut on_offs = Vec::new();
    for id in part_ids {
        let ep_light = Endpoint {
            id,
            device_types: &[DEV_TYPE_ON_OFF_LIGHT],
            clusters: &[cluster_on_off::CLUSTER],
        };
        let on_off = Rc::new(HandlerCompat(cluster_on_off::OnOffCluster::new(
            Dataver::new_rand(matter.rand()),
        )));
        handler.add(
            id,
            descriptor::ID,
            Rc::new(HandlerCompat(descriptor::DescriptorCluster::new(
                Dataver::new_rand(matter.rand()),
            ))),
        )?; // XXX better error
        handler.add(id, cluster_on_off::ID, on_off.clone())?; // XXX better error
        node.add(ep_light).await?; // XXX better error
        on_offs.push(on_off);
    }

    let cancellation_token = CancellationToken::new();
    let cancellation_token_clone = cancellation_token.clone();
    let device_id_clone = device_id.clone();
    let task = Box::pin(async move {
        loop {
            for (i, on_off) in on_offs.iter().enumerate() {
                select! {
                    () = tokio::time::sleep(tokio::time::Duration::from_secs(5)) => {},
                    () = cancellation_token_clone.cancelled() => {
                        info!("Task for device {device_id_clone} cancelled");
                        return;
                    },
                }
                on_off.0.set(!on_off.0.get());
                subscriptions.notify_changed();
                info!("Lamp {device_id_clone}/{i} toggled");
            }
        }
    });

    tokio::task::spawn_local(task);
    device_task_handlers.insert(
        device_id.clone(),
        Device {
            base_id: *base_id,
            num_devices: NUM_DEVICES,
            cancellation_token,
        },
    );
    *base_id += NUM_DEVICES + 1; // XXX

    subscriptions.notify_changed();

    Ok(())
}

async fn remove_device<const N: usize>(
    handler: DynamicAsyncMapHandler,
    node: &mut DynamicAsyncNode<'_>,
    subscriptions: &Subscriptions<N>,
    device_id: DeviceId,
    device_task_handlers: &mut HashMap<DeviceId, Device>,
) -> Result<(), std::convert::Infallible> {
    info!("Removing device {device_id}");
    let Some(Device {
        base_id,
        num_devices,
        cancellation_token,
    }) = device_task_handlers.remove(&device_id)
    else {
        log::warn!("Device {device_id} not found in task handlers");
        return Ok(());
    };

    if handler.remove_endpoint(base_id).is_none() {
        log::warn!("Failed to remove handlers for endpoint {base_id}");
    }
    if node.remove(base_id).await.is_none() {
        log::warn!("Failed to remove node {base_id}");
    }

    let part_ids = (base_id + 1)..=(base_id + num_devices);
    for id in part_ids {
        if handler.remove_endpoint(id).is_none() {
            log::warn!("Failed to remove handlers for endpoint {base_id}");
        }
        if node.remove(id).await.is_none() {
            log::warn!("Failed to remove node {id}");
        }
    }

    subscriptions.notify_changed();
    cancellation_token.cancel();

    Ok(())
}
