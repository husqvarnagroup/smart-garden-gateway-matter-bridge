use rs_matter::data_model::objects::{AsyncMetadata, Endpoint, MetadataGuard, Node};
use std::rc::Rc;
use tokio::sync::{RwLock, RwLockReadGuard};

pub struct DynamicAsyncNodeGuard<'a, 'b> {
    id: u16,
    endpoints: RwLockReadGuard<'a, Vec<Endpoint<'b>>>,
}

impl MetadataGuard for DynamicAsyncNodeGuard<'_, '_> {
    fn node(&self) -> Node<'_> {
        Node {
            id: self.id,
            endpoints: &self.endpoints,
        }
    }
}

#[derive(Clone)]
pub struct DynamicAsyncNode<'a> {
    id: u16,
    endpoints: Rc<RwLock<Vec<Endpoint<'a>>>>,
}

impl<'a> DynamicAsyncNode<'a> {
    pub fn new(id: u16, endpoints: Vec<Endpoint<'a>>) -> Self {
        Self {
            id,
            endpoints: Rc::new(RwLock::new(endpoints)),
        }
    }

    pub async fn add(&mut self, endpoint: Endpoint<'a>) -> Result<(), ()> {
        let mut endpoints = self.endpoints.write().await;
        if !endpoints.iter().any(|ep| ep.id == endpoint.id) {
            endpoints.push(endpoint);
            Ok(())
        } else {
            Err(())
        }
    }

    pub async fn remove(&mut self, endpoint_id: u16) -> Option<Endpoint<'a>> {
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
            id: self.id,
            endpoints: self.endpoints.read().await,
        }
    }
}
