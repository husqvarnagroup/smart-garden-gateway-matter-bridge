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
use std::collections::HashSet;
use std::net::UdpSocket;
use std::pin::pin;
use std::rc::Rc;
use tokio::select;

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

    let subscriptions = Box::new(Subscriptions::<NUM_SUBSCRIPTIONS>::new());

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

    let device = add_device(&matter, &handler, &mut root_node, &subscriptions)
        .await
        .unwrap(); // XXX better error

    let (bridge, bridge_handler) =
        bnw::bridge::bridge(|x| Box::pin(async move { println!("Event: {:?}", x) })).await?;

    let my_loop = async {
        loop {
            tokio::time::sleep(tokio::time::Duration::from_secs(10)).await;
            log::debug!(
                "Known devices: {:?}",
                bridge_handler.devices.borrow().keys()
            );
        }
    };

    // Poll all async tasks
    select! {
        _ = transport => {},
        _ = persist => {},
        _ = respond => {},
        _ = device => {},
        _ = bridge => {},
        _ = my_loop => {},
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

async fn add_device<'a, const N: usize>(
    matter: &'a Matter<'a>,
    handler: &'a DynamicAsyncMapHandler,
    node: &'a mut DynamicAsyncNode<'a>,
    subscriptions: &'a Subscriptions<N>,
) -> Result<std::pin::Pin<Box<dyn Future<Output = ()> + 'a>>, ()> {
    const NUM_DEVICES: EndptId = 6;
    let base_id = 2;
    let part_ids = (base_id + 1)..=(base_id + NUM_DEVICES);

    // Composed device at endpoint 2
    let ep_composed = Endpoint {
        id: base_id,
        device_types: &[DEV_TYPE_BRIDGED_NODE],
        clusters: &[descriptor::CLUSTER, BRIDGE_CLUSTER],
    };

    let parts_matcher = ComposedPartsMatcher::from_iter(part_ids.clone());
    let parts_matcher = Box::leak(Box::new(parts_matcher)); // TODO no leak
    let handler_descriptor = Rc::new(HandlerCompat(descriptor::DescriptorCluster::new_matching(
        Dataver::new_rand(matter.rand()),
        parts_matcher,
    )));
    handler.add(ep_composed.id, descriptor::ID, handler_descriptor)?; // XXX better error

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

    // This is a sample code that simulates state changes triggered by the HAL
    // Changes will be properly communicated to the Matter controllers and other Matter apps (i.e. Google Home, Alexa), thanks to subscriptions
    Ok(Box::pin(async move {
        loop {
            for (i, on_off) in on_offs.iter().enumerate() {
                tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
                on_off.0.set(!on_off.0.get());
                subscriptions.notify_changed();
                info!("Lamp {i} toggled");
            }
        }
    }))
}
