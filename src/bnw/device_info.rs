use lwm2m::consumer::{BnwConsumer, BnwConsumerError, BnwConsumerTrait};
use lwm2m::{
    Entity, EntityKind, LWM2MSERVER_SERVICE_NAME, Message, Method, Payload, PayloadWithUrn,
    Payloads, Value,
};
use std::collections::{BTreeSet, HashMap};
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
    pub device: Option<DeviceInfoDevice>,
    pub sg_common: Option<DeviceInfoSgCommon>,
}

#[derive(Debug, Clone)]
pub struct DeviceInfoDevice {
    pub manufacturer: String,
    pub serial_number: String,
    pub device_type: String,
    pub software_version: String,
}

#[derive(Debug, Clone)]
pub struct DeviceInfoSgCommon {
    pub name: String,
}

pub async fn get_device_ids(consumer: &BnwConsumer) -> Result<BTreeSet<DeviceId>, DeviceInfoError> {
    // TODO: use a simpler call as soon as lwm2mserver supports it
    get_device_infos(consumer)
        .await
        .map(|d| d.keys().cloned().collect::<BTreeSet<_>>())
}

pub async fn get_device_info(
    consumer: &BnwConsumer,
    device_id: &DeviceId,
) -> Result<Option<DeviceInfo>, DeviceInfoError> {
    // TODO: use a simpler call as soon as lwm2mserver supports it
    get_device_infos(consumer)
        .await
        .map(|d| d.get(device_id).cloned())
}

async fn get_device_infos(
    consumer: &BnwConsumer,
) -> Result<HashMap<DeviceId, DeviceInfo>, DeviceInfoError> {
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

fn parse_device_infos(
    payloads: Payloads,
) -> Result<HashMap<DeviceId, DeviceInfo>, DeviceInfoError> {
    match payloads {
        Payloads::SingleObject(PayloadWithUrn {
            data: Payload::Values(values),
            urn: None,
        }) if values.is_empty() => Ok(HashMap::new()),
        Payloads::MultiDevice(payload) => Ok(payload
            .into_iter()
            .map(|mut d| {
                let device = d.1.remove("device").and_then(|p| {
                    if let Payload::MultiResourceValues(values) = p.data {
                        parse_device_info_device(values)
                    } else {
                        None
                    }
                });
                let sg_common = d.1.remove("sg_common").and_then(|p| {
                    if let Payload::MultiResourceValues(values) = p.data {
                        parse_device_info_sg_common(values)
                    } else {
                        None
                    }
                });
                (d.0.clone(), DeviceInfo { device, sg_common })
            })
            .collect()),
        _ => Err(DeviceInfoError::ParseDeviceInfos),
    }
}

macro_rules! parse_device_info_fn {
    ($name:ident, $type:tt, $($field:ident),+) => {
        fn $name(mut values: HashMap<String, HashMap<String, Value>>) -> Option<$type> {
            let mut values = values.remove("0")?;
            Some($type {
                $(
                    $field: values.remove(stringify!($field)).and_then(|v| v.data.try_into().ok())?,
                )*
            })
        }
    };
}

parse_device_info_fn!(
    parse_device_info_device,
    DeviceInfoDevice,
    manufacturer,
    serial_number,
    device_type,
    software_version
);
parse_device_info_fn!(parse_device_info_sg_common, DeviceInfoSgCommon, name);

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
        let message = Message::try_from_json_reader(reader);
        assert!(message.is_ok(), "{}", message.unwrap_err());

        let devices = parse_device_infos(message.unwrap().payload);
        assert!(devices.is_ok(), "{}", devices.unwrap_err());

        let devices = devices.unwrap();
        let [(device_id, device_info)] = devices.iter().collect::<Vec<_>>()[..] else {
            panic!("failed to parse device info");
        };
        assert_eq!(device_id, "3034F8319C00754000000181");
        assert!(device_info.device.is_some());
        let device = device_info.device.as_ref().unwrap();
        assert_eq!(device.manufacturer, "Gardena");
        assert_eq!(device.serial_number, "00000385");
        assert_eq!(device.device_type, "Irrigation Control eco");
        assert_eq!(device.software_version, "1.3.7");
        assert!(device_info.sg_common.is_some());
        let sg_common = device_info.sg_common.as_ref().unwrap();
        assert_eq!(sg_common.name, "Captain Splish Splash");
    }
}
