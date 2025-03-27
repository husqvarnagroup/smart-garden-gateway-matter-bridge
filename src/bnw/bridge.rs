use crate::bnw::device_info;
use lwm2m::{LWM2MSERVER_URL_PREFIX, Message, consumer::BnwConsumer};
use tokio::sync::mpsc;

const MESSAGE_BUFFER_SIZE: usize = 5;

pub async fn bridge()
-> Result<std::pin::Pin<Box<dyn Future<Output = ()>>>, Box<dyn std::error::Error>> {
    let (tx, rx) = mpsc::channel(MESSAGE_BUFFER_SIZE);
    let consumer = BnwConsumer::new(LWM2MSERVER_URL_PREFIX, move |messages| {
        let tx = tx.clone();
        Box::pin(async move {
            tx.send(messages).await.unwrap();
        })
    })?;

    log::info!("Getting initial Device Infos");
    let device_infos = device_info::get_device_infos(&consumer).await?;
    log::info!("Device Infos: {:?}", device_infos);

    Ok(Box::pin(async move {
        let mut rx = rx;
        let _consumer = consumer;
        loop {
            let messages = rx.recv().await.unwrap();
            for message in &messages {
                handle_message(message)
            }
        }
    }))
}

fn handle_message(message: &Message) {
    use lwm2m::{
        Entity, EntityKind, Method, OwnedMetadata, Payload, PayloadWithUrn, Payloads, Source,
        ValueData,
    };

    log::debug!("Handle message: {:?}", message);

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
            handle_device_included(identifier);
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
            handle_device_excluded(device);
        }
        _ => {
            log::info!("unhandled message {:?}", message);
        }
    }
}

#[cfg(not(test))]
fn handle_device_included(identifier: &str) {
    log::info!("Device included: {}", identifier);
}

#[cfg(not(test))]
fn handle_device_excluded(device: &str) {
    log::info!("Device excluded: {}", device);
}

#[cfg(test)]
// mock implementation for tests
fn handle_device_included(identifier: &str) {
    tests::MOCK_DATA
        .lock()
        .unwrap()
        .push((tests::Action::Included, identifier.to_string()));
}

#[cfg(test)]
// mock implementation for tests
fn handle_device_excluded(device: &str) {
    tests::MOCK_DATA
        .lock()
        .unwrap()
        .push((tests::Action::Excluded, device.to_string()));
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    pub(super) static MOCK_DATA: Mutex<Vec<(Action, String)>> = Mutex::new(Vec::new());

    #[derive(Debug, PartialEq)]
    pub(super) enum Action {
        Included,
        Excluded,
    }

    #[test]
    fn test_included_message() {
        const MSG: &str = r#"{"op":"update","entity":{"service":"lwm2mserver","path":"includable_device/1"},"payload":{"identifier":{"vs":"301400000000004000000007","ts":1743084391},"protocol":{"vi":1,"ts":1743084391},"inclusion_started":{"vb":true,"ts":1743084391},"inclusion_completed":{"vb":true,"ts":1743084391},"inclusion_error":{"vi":0,"ts":1743084391},"_urn":"urn:oma:lwm2m:x:28170:0.1"},"metadata":{"source":"lwm2mserver","sequence":31}}"#;
        let message = Message::try_from_json_str(MSG);
        assert!(message.is_ok(), "{}", message.unwrap_err());
        let num = MOCK_DATA.lock().unwrap().len();
        handle_message(&message.unwrap());
        let mock_data = MOCK_DATA.lock().unwrap();
        assert_eq!(mock_data.len(), num + 1);
        assert_eq!(
            mock_data[num],
            (Action::Included, "301400000000004000000007".to_string())
        );
    }

    #[test]
    fn test_excluded_message() {
        const MSG: &str = r#"{"op":"delete","entity":{"device":"301400000000004000000023","path":""},"metadata":{"source":"lwm2mserver","sequence":10}}"#;
        let message = Message::try_from_json_str(MSG);
        assert!(message.is_ok(), "{}", message.unwrap_err());
        let num = MOCK_DATA.lock().unwrap().len();
        handle_message(&message.unwrap());
        let mock_data = MOCK_DATA.lock().unwrap();
        assert_eq!(mock_data.len(), num + 1);
        assert_eq!(
            mock_data[num],
            (Action::Excluded, "301400000000004000000023".to_string())
        );
    }
}
