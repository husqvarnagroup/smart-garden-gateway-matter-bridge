// SPDX-FileCopyrightText: 2026 GARDENA GmbH
//
// SPDX-License-Identifier: GPL-3.0-or-later

use crate::data_model::AlreadyRegisteredError;
use rs_matter::data_model::objects::{AsyncMetadata, Endpoint, EndptId, MetadataGuard, Node};
use std::rc::Rc;
use tokio::sync::{RwLock, RwLockReadGuard};

pub struct DynamicAsyncNodeGuard<'a, 'b> {
    endpoints: RwLockReadGuard<'a, Vec<Endpoint<'b>>>,
}

impl MetadataGuard for DynamicAsyncNodeGuard<'_, '_> {
    // NOTE: The node id is currently not used, just fill it with 0.
    // See: https://matrix.to/#/!ehijKyrlpLKAhGJzzE:matrix.org/$rGEAvfZl5a5hhihBT7cQLtLwfXPof2SMVzJ1cbs_2SI?via=matrix.org&via=yatrix.org&via=nautik.io
    fn node(&self) -> Node<'_> {
        Node {
            id: 0,
            endpoints: &self.endpoints,
        }
    }
}

#[derive(Clone)]
pub struct DynamicAsyncNode<'a> {
    endpoints: Rc<RwLock<Vec<Endpoint<'a>>>>,
}

impl<'a> DynamicAsyncNode<'a> {
    pub fn new(endpoints: Vec<Endpoint<'a>>) -> Self {
        Self {
            endpoints: Rc::new(RwLock::new(endpoints)),
        }
    }

    pub async fn add(&mut self, endpoint: Endpoint<'a>) -> Result<(), AlreadyRegisteredError> {
        let mut endpoints = self.endpoints.write().await;
        if endpoints.iter().any(|ep| ep.id == endpoint.id) {
            Err(AlreadyRegisteredError)
        } else {
            endpoints.push(endpoint);
            Ok(())
        }
    }

    pub async fn remove(&mut self, endpoint_id: EndptId) -> Option<Endpoint<'a>> {
        let mut endpoints = self.endpoints.write().await;
        let index = endpoints
            .iter()
            .enumerate()
            .find_map(|(index, ep)| (ep.id == endpoint_id).then_some(index));

        index.map(|i| endpoints.swap_remove(i))
    }
}

impl<'a> AsyncMetadata for DynamicAsyncNode<'a> {
    type MetadataGuard<'g>
        = DynamicAsyncNodeGuard<'g, 'a>
    where
        Self: 'g;

    async fn lock(&self) -> Self::MetadataGuard<'_> {
        DynamicAsyncNodeGuard {
            endpoints: self.endpoints.read().await,
        }
    }
}
