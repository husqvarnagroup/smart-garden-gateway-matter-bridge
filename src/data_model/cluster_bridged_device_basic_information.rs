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
 *
 *    SPDX-License-Identifier: Apache-2.0
 */

use core::cell::RefCell;
use rs_matter::data_model::cluster_basic_information::CapabilityMinima;
use rs_matter::data_model::objects::{
    ATTRIBUTE_LIST, Access, AttrData, AttrDataEncoder, AttrDetails, Attribute, ChangeNotifier,
    Cluster, Dataver, FEATURE_MAP, Handler, NonBlockingHandler, Quality,
};
use rs_matter::error::{Error, ErrorCode};
use rs_matter::transport::exchange::Exchange;
use rs_matter_macros::idl_import;

idl_import!(clusters = ["BridgedDeviceBasicInformation"]);

pub use bridged_device_basic_information::ID;

pub use rs_matter::data_model::cluster_basic_information::{Attributes, AttributesDiscriminants};

const SUPPORTED_MATTER_SPEC_VERSION: u32 = 0x0100_0000;

#[derive(Default, Clone)]
pub struct OwnedBasicInfoConfig {
    pub vid: u16,
    pub pid: u16,
    pub hw_ver: u16,
    pub hw_ver_str: String,
    pub sw_ver: u32,
    pub sw_ver_str: String,
    pub serial_no: String,
    pub vendor_name: String,
    pub product_name: String,
}

pub const CLUSTER: Cluster<'static> = Cluster {
    id: ID as _,
    revision: 0,
    feature_map: 0,
    attributes: &[
        FEATURE_MAP,
        ATTRIBUTE_LIST,
        Attribute::new(
            AttributesDiscriminants::DMRevision as u32,
            Access::RV,
            Quality::FIXED,
        ),
        Attribute::new(
            AttributesDiscriminants::VendorName as u32,
            Access::RV,
            Quality::FIXED,
        ),
        Attribute::new(
            AttributesDiscriminants::VendorId as u32,
            Access::RV,
            Quality::FIXED,
        ),
        Attribute::new(
            AttributesDiscriminants::ProductName as u32,
            Access::RV,
            Quality::FIXED,
        ),
        Attribute::new(
            AttributesDiscriminants::ProductId as u32,
            Access::RV,
            Quality::FIXED,
        ),
        Attribute::new(
            AttributesDiscriminants::NodeLabel as u32,
            Access::RWVM,
            Quality::N,
        ),
        Attribute::new(
            AttributesDiscriminants::HwVer as u32,
            Access::RV,
            Quality::FIXED,
        ),
        Attribute::new(
            AttributesDiscriminants::SwVer as u32,
            Access::RV,
            Quality::FIXED,
        ),
        Attribute::new(
            AttributesDiscriminants::SwVerString as u32,
            Access::RV,
            Quality::FIXED,
        ),
        Attribute::new(
            AttributesDiscriminants::SerialNo as u32,
            Access::RV,
            Quality::FIXED,
        ),
    ],
    accepted_commands: &[],
    generated_commands: &[],
};

#[derive(Clone)]
pub struct BridgedDeviceBasicInfoCluster {
    data_ver: Dataver,
    node_label: RefCell<heapless::String<32>>, // Max node-label as per the spec
    location: RefCell<heapless::String<32>>,   // TODO: whats the maximum length?
    cfg: OwnedBasicInfoConfig,
}

impl BridgedDeviceBasicInfoCluster {
    pub fn new_with_info(data_ver: Dataver, info: OwnedBasicInfoConfig) -> Self {
        Self {
            data_ver,
            node_label: RefCell::new(heapless::String::new()),
            location: RefCell::new(heapless::String::new()),
            cfg: info,
        }
    }

    pub fn set_name(&self, name: &str) {
        self.node_label.borrow_mut().truncate(0);
        self.node_label
            .borrow_mut()
            .push_str(name)
            .expect("Changing name should work!?");
        self.data_ver.changed();
    }

    pub fn read(
        &self,
        _exchange: &Exchange,
        attr: &AttrDetails,
        encoder: AttrDataEncoder,
    ) -> Result<(), Error> {
        if let Some(writer) = encoder.with_dataver(self.data_ver.get())? {
            if attr.is_system() {
                CLUSTER.read(attr.attr_id, writer)
            } else {
                // ToDo: graceful fallback if cfg is None
                // Main issue: different struct types (but with same content)
                // let cfg = &self.cfg;
                // let cfg = exchange.matter().dev_det();

                match attr.attr_id.try_into()? {
                    Attributes::DMRevision(codec) => codec.encode(writer, 1),
                    Attributes::VendorName(codec) => codec.encode(writer, &self.cfg.vendor_name),
                    Attributes::VendorId(codec) => codec.encode(writer, self.cfg.vid),
                    Attributes::ProductName(codec) => codec.encode(writer, &self.cfg.product_name),
                    Attributes::ProductId(codec) => codec.encode(writer, self.cfg.pid),
                    Attributes::NodeLabel(codec) => {
                        codec.encode(writer, self.node_label.borrow().as_str())
                    }
                    Attributes::Location(codec) => {
                        codec.encode(writer, self.location.borrow().as_str())
                    }
                    Attributes::HwVer(codec) => codec.encode(writer, self.cfg.hw_ver),
                    Attributes::HwVerString(codec) => codec.encode(writer, &self.cfg.hw_ver_str),
                    Attributes::SwVer(codec) => codec.encode(writer, self.cfg.sw_ver),
                    Attributes::SwVerString(codec) => codec.encode(writer, &self.cfg.sw_ver_str),
                    Attributes::SerialNo(codec) => codec.encode(writer, &self.cfg.serial_no),
                    Attributes::CapabilityMinima(codec) => {
                        codec.encode(
                            writer,
                            CapabilityMinima {
                                // Minimum that should be supported as per spec
                                // TODO: Report real values
                                // TODO: Restrict # of case sessions per fabric in the code
                                case_sessions_per_fabric: 3,
                                // Minimum that should be supported as per spec
                                // TODO: Report real values
                                // TODO: Restrict # of subscriptions per fabric in the code
                                subscriptions_per_fabric: 3,
                            },
                        )
                    }
                    Attributes::SpecificationVersion(codec) => {
                        codec.encode(writer, SUPPORTED_MATTER_SPEC_VERSION)
                    }
                    // TODO: Report a real value
                    Attributes::MaxPathsPerInvoke(codec) => codec.encode(writer, 1),
                }
            }
        } else {
            Ok(())
        }
    }

    pub fn write(
        &self,
        _exchange: &Exchange,
        attr: &AttrDetails,
        data: AttrData,
    ) -> Result<(), Error> {
        let data = data.with_dataver(self.data_ver.get())?;

        match attr.attr_id.try_into()? {
            Attributes::NodeLabel(codec) => {
                *self.node_label.borrow_mut() = codec
                    .decode(data)
                    .map_err(|_| Error::new(ErrorCode::InvalidAction))?
                    .try_into()
                    .unwrap();
            }
            _ => return Err(Error::new(ErrorCode::InvalidAction)),
        }

        self.data_ver.changed();

        Ok(())
    }
}

impl Handler for BridgedDeviceBasicInfoCluster {
    fn read(
        &self,
        exchange: &Exchange,
        attr: &AttrDetails,
        encoder: AttrDataEncoder,
    ) -> Result<(), Error> {
        BridgedDeviceBasicInfoCluster::read(self, exchange, attr, encoder)
    }

    fn write(&self, exchange: &Exchange, attr: &AttrDetails, data: AttrData) -> Result<(), Error> {
        BridgedDeviceBasicInfoCluster::write(self, exchange, attr, data)
    }
}

impl NonBlockingHandler for BridgedDeviceBasicInfoCluster {}

impl ChangeNotifier<()> for BridgedDeviceBasicInfoCluster {
    fn consume_change(&mut self) -> Option<()> {
        self.data_ver.consume_change(())
    }
}
