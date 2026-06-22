// SPDX-FileCopyrightText: 2026 GARDENA GmbH
//
// SPDX-License-Identifier: GPL-3.0-or-later

use crate::data_model::AlreadyRegisteredError;
use async_trait::async_trait;
use rs_matter::{
    data_model::objects::{
        AsyncHandler, AttrData, AttrDataEncoder, AttrDetails, ClusterId, CmdDataEncoder,
        CmdDetails, EndptId, HandlerCompat, NonBlockingHandler,
    },
    error::Error,
    tlv::TLVElement,
    transport::exchange::Exchange,
};
use std::cell::RefCell;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::rc::Rc;

#[async_trait(?Send)]
pub trait DynamicAsyncHandler {
    fn read_awaits(&self, _exchange: &Exchange, _attr: &AttrDetails) -> bool;
    fn write_awaits(&self, _exchange: &Exchange, _attr: &AttrDetails) -> bool;
    fn invoke_awaits(&self, _exchange: &Exchange, _cmd: &CmdDetails) -> bool;
    async fn read(
        &self,
        exchange: &Exchange<'_>,
        attr: &AttrDetails<'_>,
        encoder: AttrDataEncoder<'_, '_, '_>,
    ) -> Result<(), Error>;
    async fn write(
        &self,
        exchange: &Exchange<'_>,
        attr: &AttrDetails<'_>,
        data: AttrData<'_>,
    ) -> Result<(), Error>;
    async fn invoke(
        &self,
        exchange: &Exchange<'_>,
        cmd: &CmdDetails<'_>,
        data: &TLVElement<'_>,
        encoder: CmdDataEncoder<'_, '_, '_>,
    ) -> Result<(), Error>;
}

impl AsyncHandler for dyn DynamicAsyncHandler {
    fn read_awaits(&self, exchange: &Exchange, attr: &AttrDetails) -> bool {
        self.read_awaits(exchange, attr)
    }

    fn write_awaits(&self, exchange: &Exchange, attr: &AttrDetails) -> bool {
        self.write_awaits(exchange, attr)
    }

    fn invoke_awaits(&self, exchange: &Exchange, cmd: &CmdDetails) -> bool {
        self.invoke_awaits(exchange, cmd)
    }

    async fn read(
        &self,
        exchange: &Exchange<'_>,
        attr: &AttrDetails<'_>,
        encoder: AttrDataEncoder<'_, '_, '_>,
    ) -> Result<(), Error> {
        self.read(exchange, attr, encoder).await
    }

    async fn write(
        &self,
        exchange: &Exchange<'_>,
        attr: &AttrDetails<'_>,
        data: AttrData<'_>,
    ) -> Result<(), Error> {
        self.write(exchange, attr, data).await
    }

    async fn invoke(
        &self,
        exchange: &Exchange<'_>,
        cmd: &CmdDetails<'_>,
        data: &TLVElement<'_>,
        encoder: CmdDataEncoder<'_, '_, '_>,
    ) -> Result<(), Error> {
        self.invoke(exchange, cmd, data, encoder).await
    }
}

#[async_trait(?Send)]
impl<T> DynamicAsyncHandler for HandlerCompat<T>
where
    T: NonBlockingHandler,
{
    fn read_awaits(&self, _exchange: &Exchange, _attr: &AttrDetails) -> bool {
        false
    }

    fn write_awaits(&self, _exchange: &Exchange, _attr: &AttrDetails) -> bool {
        false
    }

    fn invoke_awaits(&self, _exchange: &Exchange, _cmd: &CmdDetails) -> bool {
        false
    }

    async fn read(
        &self,
        exchange: &Exchange<'_>,
        attr: &AttrDetails<'_>,
        encoder: AttrDataEncoder<'_, '_, '_>,
    ) -> Result<(), Error> {
        self.0.read(exchange, attr, encoder)
    }

    async fn write(
        &self,
        exchange: &Exchange<'_>,
        attr: &AttrDetails<'_>,
        data: AttrData<'_>,
    ) -> Result<(), Error> {
        self.0.write(exchange, attr, data)
    }

    async fn invoke(
        &self,
        exchange: &Exchange<'_>,
        cmd: &CmdDetails<'_>,
        data: &TLVElement<'_>,
        encoder: CmdDataEncoder<'_, '_, '_>,
    ) -> Result<(), Error> {
        self.0.invoke(exchange, cmd, data, encoder)
    }
}

#[derive(Clone)]
pub struct DynamicAsyncMapHandler {
    default_handler: Rc<dyn DynamicAsyncHandler>,
    #[allow(clippy::type_complexity)]
    handlers: Rc<RefCell<HashMap<EndptId, HashMap<ClusterId, Rc<dyn DynamicAsyncHandler>>>>>,
}

impl DynamicAsyncMapHandler {
    pub fn new(default_handler: Rc<dyn DynamicAsyncHandler>) -> Self {
        Self {
            default_handler,
            handlers: Rc::new(RefCell::new(HashMap::new())),
        }
    }

    pub fn add(
        &self,
        endpoint: EndptId,
        cluster: ClusterId,
        handler: Rc<dyn DynamicAsyncHandler>,
    ) -> Result<(), AlreadyRegisteredError> {
        let mut handlers = self.handlers.borrow_mut();
        let clusters = handlers.entry(endpoint).or_default();
        match clusters.entry(cluster) {
            Entry::Vacant(v) => {
                v.insert(handler);
                Ok(())
            }
            Entry::Occupied(_) => Err(AlreadyRegisteredError),
        }
    }

    pub fn remove_endpoint(
        &self,
        endpoint: EndptId,
    ) -> Option<HashMap<ClusterId, Rc<dyn DynamicAsyncHandler>>> {
        let mut handlers = self.handlers.borrow_mut();
        handlers.remove(&endpoint)
    }

    fn get_handler(&self, endpoint: EndptId, cluster: ClusterId) -> Rc<dyn DynamicAsyncHandler> {
        let handlers = self.handlers.borrow_mut();
        handlers
            .get(&endpoint)
            .and_then(|h| h.get(&cluster))
            .unwrap_or(&self.default_handler)
            .clone()
    }
}

impl AsyncHandler for DynamicAsyncMapHandler {
    async fn read(
        &self,
        exchange: &Exchange<'_>,
        attr: &AttrDetails<'_>,
        encoder: AttrDataEncoder<'_, '_, '_>,
    ) -> Result<(), Error> {
        let handler = self.get_handler(attr.endpoint_id, attr.cluster_id);
        handler.read(exchange, attr, encoder).await
    }

    async fn write(
        &self,
        exchange: &Exchange<'_>,
        attr: &AttrDetails<'_>,
        data: AttrData<'_>,
    ) -> Result<(), Error> {
        let handler = self.get_handler(attr.endpoint_id, attr.cluster_id);
        handler.write(exchange, attr, data).await
    }

    async fn invoke(
        &self,
        exchange: &Exchange<'_>,
        cmd: &CmdDetails<'_>,
        data: &TLVElement<'_>,
        encoder: CmdDataEncoder<'_, '_, '_>,
    ) -> Result<(), Error> {
        let handler = self.get_handler(cmd.endpoint_id, cmd.cluster_id);
        handler.invoke(exchange, cmd, data, encoder).await
    }
}
