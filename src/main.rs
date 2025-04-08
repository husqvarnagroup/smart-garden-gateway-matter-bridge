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

mod bnw;
mod data_model;
mod dev_att;

use crate::bnw::device_info::{DeviceId, DeviceInfo};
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
use rs_matter::data_model::objects::*;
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
use std::pin::pin;
use std::rc::Rc;
use tokio::select;
use tokio_util::sync::CancellationToken;

const NUM_SUBSCRIPTIONS: usize = 20;
const NUM_HANDLERS: usize = 20;
const NUM_BUSY_HANDLERS: usize = 20;

static DEV_DET: BasicInfoConfig = BasicInfoConfig {
    vid: 0xFFF1,
    pid: 0x8001,
    hw_ver: 2,
    sw_ver: 1,
    sw_ver_str: "1",
    serial_no: "aabbccdd",
    device_name: "OnOff Light",
    product_name: "Light123",
    vendor_name: "Vendor PQR",
};

static DEV_COMM: BasicCommData = BasicCommData {
    password: 20202021,
    discriminator: 3840,
};

static DEV_ATT: dev_att::HardCodedDevAtt = dev_att::HardCodedDevAtt::new();

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let local = tokio::task::LocalSet::new();
    local.run_until(run()).await
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::init_from_env(
        env_logger::Env::default().filter_or(env_logger::DEFAULT_FILTER_ENV, "info"),
    );

    let matter = Box::new(Matter::new(
        &DEV_DET,
        DEV_COMM,
        &DEV_ATT,
        // NOTE:
        // For `no_std` environments, provide your own epoch and rand functions here
        MdnsService::Builtin,
        rs_matter::utils::epoch::sys_epoch,
        rs_matter::utils::rand::sys_rand,
        MATTER_PORT,
    ));

    matter.initialize_transport_buffers()?;

    info!("Matter initialized");

    let buffers = Box::new(PooledBuffers::<10, NoopRawMutex, IMBuffer>::new(0));

    info!("IM buffers initialized");

    // Root endpoint
    let mut root_node = DynamicAsyncNode::new(
        0,
        vec![root_endpoint::endpoint(
            0,
            root_endpoint::OperNwType::Ethernet,
        )],
    );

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

    let subscriptions = Rc::new(Subscriptions::<NUM_SUBSCRIPTIONS>::new());

    // Create a responder capable of handling up to NUM_SUBSCRIPTIONS subscriptions
    // All other subscription requests will be turned down with "resource exhausted"
    let responder = Box::new(DefaultResponder::new(
        &matter,
        &*buffers,
        &subscriptions,
        (root_node.clone(), handler.clone()),
    ));

    // Run the responder with up to NUM_RESPONDERS handlers (i.e. 4 exchanges can be handled simultaneously)
    // Clients trying to open more exchanges than the ones currently running will get "I'm busy, please try again later"
    let respond = pin!(responder.run::<NUM_HANDLERS, NUM_BUSY_HANDLERS>());

    // NOTE:
    // When using a custom UDP stack (e.g. for `no_std` environments), replace with a UDP socket bind for your custom UDP stack
    // The returned socket should be splittable into two halves, where each half implements `UdpSend` and `UdpReceive` respectively
    let socket = async_io::Async::<UdpSocket>::bind(MATTER_SOCKET_BIND_ADDR)?;

    // Run the Matter transport
    let transport = pin!(matter.run(&socket, &socket, DiscoveryCapabilities::IP));

    // NOTE:
    // Replace with your own persister for e.g. `no_std` environments
    let mut psm = Box::new(Psm::<4096>::new());

    let dir = std::env::temp_dir().join("rs-matter");

    psm.load(&dir, &matter)?;

    let persist = pin!(psm.run(dir, &matter));

    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let (bnw_bridge, bnw_bridge_handler) = bnw::bridge::bridge(move |e| {
        Box::pin({
            let tx = tx.clone();
            async move { tx.send(e).await.unwrap() }
        })
    })
    .await?;

    let bnw_bridge_loop = async {
        let mut device_task_handlers = HashMap::new();
        let mut base_id = 2;

        // add initial devices
        let device_infos: Vec<_> = bnw_bridge_handler
            .devices
            .borrow()
            .values()
            .cloned()
            .collect();
        for device_info in device_infos {
            add_device(
                &matter,
                handler.clone(),
                &mut root_node,
                subscriptions.clone(),
                &mut base_id,
                &device_info,
                &mut device_task_handlers,
            )
            .await
            .unwrap(); // XXX better error
        }

        loop {
            let timer = tokio::time::sleep(tokio::time::Duration::from_secs(10));
            select! {
                received = rx.recv() => {
                    match received {
                        Some(bnw::bridge::BridgeEvent::DeviceIncluded(device_id)) => {
                            let device_info = bnw_bridge_handler.devices.borrow()[&device_id].clone(); // handle missing
                            add_device(
                                &matter,
                                handler.clone(),
                                &mut root_node,
                                subscriptions.clone(),
                                &mut base_id,
                                &device_info,
                                &mut device_task_handlers,
                            )
                            .await
                            .unwrap(); // XXX better error
                        }
                        Some(bnw::bridge::BridgeEvent::DeviceExcluded(device_id)) => {
                            remove_device(
                                handler.clone(),
                                &mut root_node,
                                subscriptions.clone(),
                                device_id,
                                &mut device_task_handlers,
                            )
                            .await
                            .unwrap(); // XXX better error;
                        }
                        None => {
                            log::error!("Channel closed");
                            break;
                        }
                    };
                },
                _ = timer => {
                    // TODO: not the best way, timer is always cancelled
                    log::debug!(
                        "Known devices: {:?}",
                        bnw_bridge_handler.devices.borrow().keys()
                    );
                }
            }
        }
    };

    // Poll all async tasks
    select! {
        _ = transport => {},
        _ = persist => {},
        _ = respond => {},
        _ = bnw_bridge => {},
        _ = bnw_bridge_loop => {},
    }

    unreachable!();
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

async fn add_device<const N: usize>(
    matter: &Matter<'static>,
    handler: DynamicAsyncMapHandler,
    node: &mut DynamicAsyncNode<'_>,
    subscriptions: Rc<Subscriptions<N>>,
    base_id: &mut EndptId,
    device_info: &DeviceInfo,
    device_task_handlers: &mut HashMap<DeviceId, Device>,
) -> Result<(), ()> {
    info!("Adding device {}", device_info.id);

    const NUM_DEVICES: EndptId = 6; // TODO, dynamic
    // TODO, watch out for overflow
    let part_ids = (*base_id + 1)..=(*base_id + NUM_DEVICES);

    // Composed device at endpoint 2
    let ep_composed = Endpoint {
        id: *base_id,
        device_types: &[DEV_TYPE_BRIDGED_NODE],
        clusters: &[descriptor::CLUSTER, BRIDGE_CLUSTER],
    };

    let parts_matcher = ComposedPartsMatcher::from_iter(part_ids.clone());
    let parts_matcher = Box::leak(Box::new(parts_matcher)); // TODO XXX no leak
    let handler_descriptor = Rc::new(HandlerCompat(descriptor::DescriptorCluster::new_matching(
        Dataver::new_rand(matter.rand()),
        parts_matcher,
    )));
    handler.add(ep_composed.id, descriptor::ID, handler_descriptor)?; // XXX better error

    // TODO: use fields from device_info
    let bridged_info = OwnedBasicInfoConfig {
        sw_ver_str: "asdf".to_string(),
        serial_no: "xyz".to_string(),
        vendor_name: "abc".to_string(),
        product_name: "def".to_string(),
        ..Default::default()
    };
    let handler_bridged = Rc::new(HandlerCompat(
        cluster_bridged_device_basic_information::BridgedDeviceBasicInfoCluster::new_with_info(
            Dataver::new_rand(matter.rand()),
            bridged_info,
        ),
    ));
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
        handler.add(id, cluster_on_off::ID, on_off.clone())?;
        node.add(ep_light).await?; // XXX better error
        on_offs.push(on_off);
    }

    let cancellation_token = CancellationToken::new();
    let cancellation_token_clone = cancellation_token.clone();
    let device_id = device_info.id.clone();
    let subscriptions_clone = subscriptions.clone();
    let task = Box::pin(async move {
        loop {
            for (i, on_off) in on_offs.iter().enumerate() {
                select! {
                    _ = tokio::time::sleep(tokio::time::Duration::from_secs(5)) => {},
                    _ = cancellation_token_clone.cancelled() => {
                        info!("Task for device {device_id} cancelled");
                        return;
                    },
                }
                on_off.0.set(!on_off.0.get());
                subscriptions_clone.notify_changed();
                info!("Lamp {device_id}/{i} toggled");
            }
        }
    });

    tokio::task::spawn_local(task);
    device_task_handlers.insert(
        device_info.id.clone(),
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
    subscriptions: Rc<Subscriptions<N>>,
    device_id: DeviceId,
    device_task_handlers: &mut HashMap<DeviceId, Device>,
) -> Result<(), ()> {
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

    // TODO: why not implement handler to remove all from an ID?
    if handler.remove(base_id, descriptor::ID).is_none() {
        log::warn!("Failed to remove descriptor cluster for {base_id}");
    };
    if handler
        .remove(base_id, cluster_bridged_device_basic_information::ID)
        .is_none()
    {
        log::warn!("Failed to remove bridged device basic information cluster for {base_id}");
    };
    if node.remove(base_id).await.is_none() {
        log::warn!("Failed to remove node {base_id}");
    }

    let part_ids = (base_id + 1)..=(base_id + num_devices);
    for id in part_ids {
        if handler.remove(id, descriptor::ID).is_none() {
            log::warn!("Failed to remove descriptor cluster for {id}");
        };
        if handler.remove(id, cluster_on_off::ID).is_none() {
            log::warn!("Failed to remove bridged device basic information cluster for {id}");
        };
        if node.remove(id).await.is_none() {
            log::warn!("Failed to remove node {id}");
        }
    }

    subscriptions.notify_changed();
    cancellation_token.cancel();

    Ok(())
}
