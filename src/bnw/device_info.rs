use lwm2m::consumer::{BnwConsumer, BnwConsumerError, BnwConsumerTrait};
use lwm2m::{
    Entity, EntityKind, LWM2MSERVER_SERVICE_NAME, Message, Method, Payload, PayloadWithUrn,
    Payloads,
};
use std::collections::BTreeSet;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum DeviceInfoError {
    #[error("Failed to parse device infos.")]
    ParseDeviceInfos,
    #[error(transparent)]
    BnwConsumer(#[from] BnwConsumerError),
    #[error(transparent)]
    Other(#[from] Box<dyn std::error::Error>),
}

pub type DeviceId = String;

#[derive(Debug, Clone)]
pub struct DeviceInfo {
    pub id: DeviceId,
    // TODO: add more fields
}

pub async fn get_device_ids(consumer: &BnwConsumer) -> Result<BTreeSet<DeviceId>, DeviceInfoError> {
    // TODO: use a simpler call as soon as lwm2mserver supports it
    get_device_infos(consumer).await.map(|d| {
        d.iter()
            .map(|device| device.id.clone())
            .collect::<BTreeSet<_>>()
    })
}

async fn get_device_infos(consumer: &BnwConsumer) -> Result<Vec<DeviceInfo>, DeviceInfoError> {
    let payloads = consumer
        .request(&Message {
            operation: Method::Read,
            entity: Some(Entity {
                path: std::path::PathBuf::from("devices"),
                kind: EntityKind::Gateway {
                    service: LWM2MSERVER_SERVICE_NAME.to_string(),
                },
            }),
            payload: Payloads::None,
            metadata: None,
            success: None,
        })
        .await?;
    parse_device_infos(payloads)
}

fn parse_device_infos(payloads: Payloads) -> Result<Vec<DeviceInfo>, DeviceInfoError> {
    match payloads {
        Payloads::SingleObject(PayloadWithUrn {
            data: Payload::Values(values),
            urn: None,
        }) if values.is_empty() => Ok(vec![]),
        Payloads::MultiDevice(payload) => Ok(payload
            .into_iter()
            .map(|d| DeviceInfo { id: d.0 })
            .collect()),
        _ => Err(DeviceInfoError::ParseDeviceInfos),
    }
    // TODO: extend
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_empty_device_info() {
        const MSG: &str = r#"{"payload":{},"success":true}"#;
        let message = Message::try_from_json_str(MSG);
        assert!(message.is_ok(), "{}", message.unwrap_err());
        let devices = parse_device_infos(message.unwrap().payload).unwrap();
        assert_eq!(devices.len(), 0);
    }

    #[test]
    fn test_parse_device_infos() {
        let file = std::fs::File::open("test/device_jsons/ic24_eco.json").unwrap();
        let reader = std::io::BufReader::new(file);
        let messages = Message::try_from_json_reader(reader);
        assert!(messages.is_ok(), "{}", messages.unwrap_err());

        let devices = parse_device_infos(messages.unwrap().payload).unwrap();
        let [DeviceInfo { id }] = &devices[..] else {
            panic!("failed to parse device info");
        };
        assert_eq!(id, "3034F8319C00754000000181");
        // TODO: extend
    }
}
