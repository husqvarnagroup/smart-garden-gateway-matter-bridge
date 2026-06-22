// SPDX-FileCopyrightText: 2026 GARDENA GmbH
//
// SPDX-License-Identifier: GPL-3.0-or-later

pub mod cluster_bridged_device_basic_information;
pub mod device_types;
pub mod dynamic_async_handler;
pub mod dynamic_async_node;

#[derive(thiserror::Error, Debug)]
#[error("Already registered")]
pub struct AlreadyRegisteredError;
