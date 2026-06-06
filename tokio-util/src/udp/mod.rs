#![cfg(not(loom))]

//! UDP 帧化（framing）。
//!
//! 本模块导出 [`UdpFramed`]：把以「数据报」为单位收发的 `UdpSocket`，借助 `Encoder`/`Decoder`
//! 适配成以「帧」为单位的 `Stream` + `Sink`。

mod frame;
pub use frame::UdpFramed;
