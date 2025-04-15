use crate::bnw::device_info::{self, DeviceId};
use lwm2m::{LWM2MSERVER_URL_PREFIX, Message, consumer::BnwConsumer};
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::pin::Pin;
use std::rc::Rc;
use thiserror::Error;
use tokio::{select, sync::mpsc};
use tokio_util::sync::CancellationToken;

const MESSAGE_BUFFER_SIZE: usize = 5;

#[derive(Error, Debug)]
pub enum Lwm2mConsumerError {
    #[error(transparent)]
    BnwConsumer(#[from] lwm2m::consumer::BnwConsumerError),
    #[error(transparent)]
    DeviceInfo(#[from] device_info::DeviceInfoError),
}

#[derive(Debug, PartialEq)]
pub enum Lwm2mConsumerEvent {
    DeviceIncluded(DeviceId),
    DeviceExcluded(DeviceId),
}

#[derive(Clone)]
pub struct Lwm2mConsumer {
    middle: Rc<Middle>,
}

struct Middle {
    inner: Inner,
}

// Only the inner and outer types are Clone, but not the middle which closes the connection on drop.
#[derive(Clone)]
struct Inner {
    cancellation_token: CancellationToken,
    device_ids: Rc<RefCell<BTreeSet<DeviceId>>>,
}

impl Lwm2mConsumer {
    pub async fn new<'a, F, G>(
        event_callback: F,
    ) -> Result<(Self, Pin<Box<dyn Future<Output = ()> + 'a>>), Lwm2mConsumerError>
    where
        F: Fn(Lwm2mConsumerEvent) -> G + 'a,
        G: Future<Output = ()>,
    {
        let (tx, rx) = mpsc::channel(MESSAGE_BUFFER_SIZE);
        let bnw_consumer = BnwConsumer::new(LWM2MSERVER_URL_PREFIX, move |messages| {
            let tx = tx.clone();
            Box::pin(async move {
                tx.send(messages).await.unwrap();
            })
        })?;

        log::info!("Getting initial Device IDs");
        let device_ids = device_info::get_device_ids(&bnw_consumer).await?;
        log::info!("Device IDs: {device_ids:?}");

        let inner = Inner {
            cancellation_token: CancellationToken::new(),
            device_ids: Rc::new(RefCell::new(device_ids)),
        };
        let inner_clone = inner.clone();

        let task = Box::pin(async move {
            let mut rx = rx;
            // Hold a reference to the BnwConsumer in this future to keep the subscription open.
            // Clippy false positive, see: https://github.com/rust-lang/rust-clippy/issues/14592
            #[allow(clippy::no_effect_underscore_binding)]
            let _bnw_consumer = bnw_consumer;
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
            log::info!("Shutting down Lwm2mConsumer task");
        });

        Ok((
            Self {
                middle: Rc::new(Middle { inner }),
            },
            task,
        ))
    }

    // TODO: change to an API without cloning
    pub fn get_device_ids(&self) -> Vec<DeviceId> {
        self.middle
            .inner
            .device_ids
            .borrow()
            .iter()
            .cloned()
            .collect()
    }
}

impl Inner {
    async fn handle_message<F, G>(&self, event_callback: F, message: &Message)
    where
        F: Fn(Lwm2mConsumerEvent) -> G,
        G: Future<Output = ()>,
    {
        use lwm2m::{
            Entity, EntityKind, Method, OwnedMetadata, Payload, PayloadWithUrn, Payloads, Source,
            ValueData,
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
                    Payloads::SingleObject(PayloadWithUrn {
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
                && service == "lwm2mserver"
                && urn == "urn:oma:lwm2m:x:28170:0.1"
                && source == "lwm2mserver"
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
                if self.device_ids.borrow_mut().insert(identifier.to_string()) {
                    event_callback(Lwm2mConsumerEvent::DeviceIncluded(identifier.to_string()))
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
                payload: Payloads::None,
                metadata:
                    Some(OwnedMetadata {
                        source: Source::Source(source),
                        sequence: _,
                    }),
                success: None,
            } if path.as_os_str().is_empty() && source == "lwm2mserver" => {
                if self.device_ids.borrow_mut().remove(device) {
                    event_callback(Lwm2mConsumerEvent::DeviceExcluded(device.to_string())).await;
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

impl Drop for Middle {
    fn drop(&mut self) {
        self.inner.cancellation_token.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    thread_local! {
        static MOCK_DATA: RefCell<Vec<Lwm2mConsumerEvent>> = const { RefCell::new(Vec::new()) };
    }

    fn reset_mock_data() {
        MOCK_DATA.with_borrow_mut(Vec::clear);
    }

    async fn mock_event_handler(event: Lwm2mConsumerEvent) {
        MOCK_DATA.with_borrow_mut(|v| v.push(event));
    }

    fn create_mock_devices() -> Rc<RefCell<BTreeSet<DeviceId>>> {
        Rc::new(RefCell::new(BTreeSet::from([
            "301400000000004000000023".to_string(),
            "301400000000004000000042".to_string(),
        ])))
    }

    #[tokio::test]
    async fn test_included_message() {
        const MSG: &str = r#"{"op":"update","entity":{"service":"lwm2mserver","path":"includable_device/1"},"payload":{"identifier":{"vs":"301400000000004000000007","ts":1743084391},"protocol":{"vi":1,"ts":1743084391},"inclusion_started":{"vb":true,"ts":1743084391},"inclusion_completed":{"vb":true,"ts":1743084391},"inclusion_error":{"vi":0,"ts":1743084391},"_urn":"urn:oma:lwm2m:x:28170:0.1"},"metadata":{"source":"lwm2mserver","sequence":31}}"#;
        let message = Message::try_from_json_str(MSG);
        assert!(message.is_ok(), "{}", message.unwrap_err());

        reset_mock_data();
        let devices = create_mock_devices();

        let lwm2m_consumer = Lwm2mConsumer {
            middle: Rc::new(Middle {
                inner: Inner {
                    cancellation_token: CancellationToken::new(),
                    device_ids: devices.clone(),
                },
            }),
        };

        lwm2m_consumer
            .middle
            .inner
            .handle_message(mock_event_handler, &message.unwrap())
            .await;

        MOCK_DATA.with_borrow(|mock_data| {
            assert_eq!(
                mock_data[..],
                [Lwm2mConsumerEvent::DeviceIncluded(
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
        let message = Message::try_from_json_str(MSG);
        assert!(message.is_ok(), "{}", message.unwrap_err());

        reset_mock_data();
        let devices = create_mock_devices();

        let lwm2m_consumer = Lwm2mConsumer {
            middle: Rc::new(Middle {
                inner: Inner {
                    cancellation_token: CancellationToken::new(),
                    device_ids: devices.clone(),
                },
            }),
        };

        lwm2m_consumer
            .middle
            .inner
            .handle_message(mock_event_handler, &message.unwrap())
            .await;

        MOCK_DATA.with_borrow(|mock_data| {
            assert_eq!(
                mock_data[..],
                [Lwm2mConsumerEvent::DeviceExcluded(
                    "301400000000004000000023".to_string()
                )]
            );
        });

        let d = devices.borrow().iter().cloned().collect::<Vec<_>>();
        assert_eq!(d, vec!["301400000000004000000042"]);
    }
}
