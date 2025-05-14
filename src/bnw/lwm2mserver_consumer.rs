use crate::bnw::device_info::{self, DeviceId, DeviceInfoError};
pub use lwm2m::bnw_consumer::BnwConsumer;
use lwm2m::{Message, ObjectsPayload, bnw_consumer, lwm2mserver};
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::pin::Pin;
use std::rc::Rc;
use tokio::{select, sync::mpsc};
use tokio_util::sync::CancellationToken;

const MESSAGE_BUFFER_SIZE: usize = 5;

#[derive(thiserror::Error, Debug)]
pub enum Lwm2mserverConsumerError {
    #[error(transparent)]
    BnwConsumer(#[from] bnw_consumer::Error),
    #[error(transparent)]
    DeviceInfo(#[from] DeviceInfoError),
}

#[derive(Debug, PartialEq)]
pub enum Lwm2mserverConsumerEvent {
    DeviceIncluded(DeviceId),
    DeviceExcluded(DeviceId),
}

#[derive(Clone)]
pub struct Lwm2mserverConsumer<B: bnw_consumer::Trait> {
    middle: Rc<Middle<B>>,
}

struct Middle<B: bnw_consumer::Trait> {
    inner: Inner<B>,
}

// Only the inner and outer types are Clone, but not the middle which closes the connection on drop.
#[derive(Clone)]
struct Inner<B: bnw_consumer::Trait> {
    cancellation_token: CancellationToken,
    // The outer Rc is used as a smart pointer to make this struct Clone. The inner Rc is used for
    // its copy-on-write functionality to be able to retrieve a snapshot of the data without having
    // to copy everything all the time.
    device_ids: Rc<RefCell<Rc<BTreeSet<DeviceId>>>>,
    bnw_consumer: B,
}

impl Lwm2mserverConsumer<BnwConsumer> {
    pub async fn new<'a, F, G>(
        event_callback: F,
    ) -> Result<(Self, Pin<Box<dyn Future<Output = ()> + 'a>>), Lwm2mserverConsumerError>
    where
        F: Fn(Lwm2mserverConsumerEvent) -> G + 'a,
        G: Future<Output = ()>,
    {
        let (tx, rx) = mpsc::channel(MESSAGE_BUFFER_SIZE);
        let bnw_consumer = BnwConsumer::new(
            lwm2mserver::URL_PREFIX,
            lwm2mserver::SERVICE_NAME,
            move |messages| {
                let tx = tx.clone();
                Box::pin(async move {
                    tx.send(messages).await.unwrap();
                })
            },
        )?;

        log::info!("Getting initial Device IDs");
        let device_ids = device_info::get_device_ids(&bnw_consumer).await?;
        log::info!("Device IDs: {device_ids:?}");

        let inner = Inner {
            cancellation_token: CancellationToken::new(),
            device_ids: Rc::new(RefCell::new(Rc::new(device_ids))),
            bnw_consumer,
        };
        let inner_clone = inner.clone();

        let task = Box::pin(async move {
            let mut rx = rx;
            loop {
                select! {
                    Some(messages) = rx.recv() => {
                        for message in &messages {
                            inner_clone.handle_message(&event_callback, message).await;
                        }
                    }
                    () = inner_clone.cancellation_token.cancelled() => {
                        break;
                    }
                    else => {
                        log::error!("Failed to receive message from channel");
                        break;
                    }
                }
            }
            log::info!("Shutting down Lwm2mserverConsumer task");
        });

        Ok((
            Self {
                middle: Rc::new(Middle { inner }),
            },
            task,
        ))
    }

    pub fn get_cached_device_ids(&self) -> Rc<BTreeSet<DeviceId>> {
        self.middle.inner.device_ids.borrow().clone()
    }

    pub async fn get_device_info(
        &self,
        device_id: &DeviceId,
    ) -> Result<Option<device_info::DeviceInfo>, DeviceInfoError> {
        device_info::get_device_info(&self.middle.inner.bnw_consumer, device_id).await
    }
}

impl<B: bnw_consumer::Trait> Inner<B> {
    async fn handle_message<F, G>(&self, event_callback: F, message: &Message<ObjectsPayload>)
    where
        F: Fn(Lwm2mserverConsumerEvent) -> G,
        G: Future<Output = ()>,
    {
        use lwm2m::{
            Entity, EntityKind, Method, ObjectsPayload, OwnedMetadata, Payload, PayloadWithUrn,
            Source, ValueData,
        };

        log::trace!("Handle message: {:?}", message);

        match message {
            Message {
                operation: Method::Update,
                entity:
                    Some(Entity {
                        path,
                        kind: EntityKind::Gateway { service },
                    }),
                payload:
                    ObjectsPayload::Single(PayloadWithUrn {
                        data: Payload::Values(payload),
                        urn: Some(urn),
                    }),
                metadata:
                    Some(OwnedMetadata {
                        source: Source::Source(source),
                        sequence: _,
                    }),
                success: None,
            } if path.starts_with("includable_device/")
                && service == lwm2mserver::SERVICE_NAME
                && urn == "urn:oma:lwm2m:x:28170:0.1"
                && source == lwm2mserver::SERVICE_NAME
                && matches!(
                    payload.get("inclusion_completed"),
                    Some(lwm2m::Value {
                        data: ValueData::Boolean(Some(true)),
                        time: _,
                    })
                ) =>
            {
                let Some(lwm2m::Value {
                    data: ValueData::String(Some(identifier)),
                    time: _,
                }) = payload.get("identifier")
                else {
                    log::error!("Missing identifier in includable_device update message");
                    return;
                };
                if Rc::make_mut(&mut *RefCell::borrow_mut(&*self.device_ids))
                    .insert(identifier.to_string())
                {
                    event_callback(Lwm2mserverConsumerEvent::DeviceIncluded(
                        identifier.to_string(),
                    ))
                    .await;
                } else {
                    log::warn!(
                        "Device {} was already present while inserting and was replaced",
                        identifier
                    );
                }
            }
            Message {
                operation: Method::Delete,
                entity:
                    Some(Entity {
                        path,
                        kind: EntityKind::Device { device },
                    }),
                payload: ObjectsPayload::None,
                metadata:
                    Some(OwnedMetadata {
                        source: Source::Source(source),
                        sequence: _,
                    }),
                success: None,
            } if path.as_os_str().is_empty() && source == lwm2mserver::SERVICE_NAME => {
                if Rc::make_mut(&mut *RefCell::borrow_mut(&*self.device_ids)).remove(device) {
                    event_callback(Lwm2mserverConsumerEvent::DeviceExcluded(device.to_string()))
                        .await;
                } else {
                    log::warn!("Device {} not found in devices while removing", device);
                }
            }
            _ => {
                log::info!(
                    "unhandled message {:?} {:?}",
                    message.operation,
                    message.entity
                );
            }
        }
    }
}

impl<B: bnw_consumer::Trait> Drop for Middle<B> {
    fn drop(&mut self) {
        self.inner.cancellation_token.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lwm2m::Payloads;

    thread_local! {
        static MOCK_DATA: RefCell<Vec<Lwm2mserverConsumerEvent >> = const { RefCell::new(Vec::new()) };
    }

    fn reset_mock_data() {
        MOCK_DATA.with_borrow_mut(Vec::clear);
    }

    async fn mock_event_handler(event: Lwm2mserverConsumerEvent) {
        MOCK_DATA.with_borrow_mut(|v| v.push(event));
    }

    fn create_mock_devices() -> Rc<RefCell<Rc<BTreeSet<DeviceId>>>> {
        Rc::new(RefCell::new(Rc::new(BTreeSet::from([
            "301400000000004000000023".to_string(),
            "301400000000004000000042".to_string(),
        ]))))
    }

    #[derive(Clone)]
    struct StubBnwConsumer {}

    impl bnw_consumer::Trait for StubBnwConsumer {
        async fn request<T: Payloads, S: Payloads + Sync>(
            &self,
            _request: &Message<S>,
        ) -> Result<T, bnw_consumer::Error> {
            unreachable!()
        }

        async fn include(&self, _includable_device_id: &str) -> Result<(), bnw_consumer::Error> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn test_included_message() {
        const MSG: &str = r#"{"op":"update","entity":{"service":"lwm2mserver","path":"includable_device/1"},"payload":{"identifier":{"vs":"301400000000004000000007","ts":1743084391},"protocol":{"vi":1,"ts":1743084391},"inclusion_started":{"vb":true,"ts":1743084391},"inclusion_completed":{"vb":true,"ts":1743084391},"inclusion_error":{"vi":0,"ts":1743084391},"_urn":"urn:oma:lwm2m:x:28170:0.1"},"metadata":{"source":"lwm2mserver","sequence":31}}"#;
        let message = Message::<ObjectsPayload>::try_from_json_str(MSG);
        assert!(message.is_ok(), "{}", message.unwrap_err());

        reset_mock_data();
        let devices = create_mock_devices();

        let lwm2mserver_consumer = Lwm2mserverConsumer {
            middle: Rc::new(Middle {
                inner: Inner {
                    cancellation_token: CancellationToken::new(),
                    device_ids: devices.clone(),
                    bnw_consumer: StubBnwConsumer {},
                },
            }),
        };

        lwm2mserver_consumer
            .middle
            .inner
            .handle_message(mock_event_handler, &message.unwrap())
            .await;

        MOCK_DATA.with_borrow(|mock_data| {
            assert_eq!(
                mock_data[..],
                [Lwm2mserverConsumerEvent::DeviceIncluded(
                    "301400000000004000000007".to_string()
                )]
            );
        });

        let d = devices.borrow().iter().cloned().collect::<Vec<_>>();
        assert_eq!(
            d,
            vec![
                "301400000000004000000007",
                "301400000000004000000023",
                "301400000000004000000042"
            ]
        );
    }

    #[tokio::test]
    async fn test_excluded_message() {
        const MSG: &str = r#"{"op":"delete","entity":{"device":"301400000000004000000023","path":""},"metadata":{"source":"lwm2mserver","sequence":10}}"#;
        let message = Message::<ObjectsPayload>::try_from_json_str(MSG);
        assert!(message.is_ok(), "{}", message.unwrap_err());

        reset_mock_data();
        let devices = create_mock_devices();

        let lwm2mserver_consumer = Lwm2mserverConsumer {
            middle: Rc::new(Middle {
                inner: Inner {
                    cancellation_token: CancellationToken::new(),
                    device_ids: devices.clone(),
                    bnw_consumer: StubBnwConsumer {},
                },
            }),
        };

        lwm2mserver_consumer
            .middle
            .inner
            .handle_message(mock_event_handler, &message.unwrap())
            .await;

        MOCK_DATA.with_borrow(|mock_data| {
            assert_eq!(
                mock_data[..],
                [Lwm2mserverConsumerEvent::DeviceExcluded(
                    "301400000000004000000023".to_string()
                )]
            );
        });

        let d = devices.borrow().iter().cloned().collect::<Vec<_>>();
        assert_eq!(d, vec!["301400000000004000000042"]);
    }
}
