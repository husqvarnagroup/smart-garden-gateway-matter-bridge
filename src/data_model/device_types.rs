use rs_matter::data_model::objects::DeviceType;

pub const DEV_TYPE_BRIDGED_NODE: DeviceType = DeviceType {
    dtype: 0x0013,
    drev: 2,
};

pub const DEV_TYPE_AGGREGATOR_NODE: DeviceType = DeviceType {
    dtype: 0x00E,
    drev: 1,
};
