//! Writer-module for the datasets making up an `NXevent_data` group.
//!
//! This is the main writer module for event-mode neutron data.
//!
//! This module adds the following datasets to it's parent group:
//! - `event_frame_number`
//! - `event_id`
//! - `event_index`
//! - `event_time_offset`
//! - `event_time_zero`
//! - `total_counts`
//!
//! ## Configuration
//!
//! This writer module is configured with a [`NXeventdataConfig`] instance.
use crate::hdf::attr::add_simple_string_attribute;
use crate::hdf::dataset::AppendableDataset1D;
use crate::run_writer::run_start_parameters::RunStartParameters;
use crate::stream::traits::KafkaMessageMeta;
use crate::subscription::{Subscription, SubscriptionKey};
use crate::writer_module::{
    WriterModule, WriterModuleCreateResult, WriterModuleCreationError, WriterModuleError,
    WriterModuleSpec,
};
use crate::writer_modules::util::frame_tracker::{PartialFrame, RunFrameTracker};
use isis_streaming_data_types::DeserializedMessage;
use isis_streaming_data_types::flatbuffers_generated::run_stop_6s4t::RunStop;
use log::{debug, warn};
use serde::Deserialize;
use std::time::Duration;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NXeventdataConfig {
    /// The Kafka topic on which to listen for event data,
    /// for example `inst_events`.
    pub topic: String,

    /// The Kafka topic on which to listen for veto config messages,
    /// for example `inst_vetoConfig`.
    pub veto_config_topic: String,

    /// Initially-enabled vetoes. These may be modified by a subsequently
    /// received ``vc00`` message.
    pub initial_enabled_vetoes: u32,

    /// The GZIP compression level to use for event datasets (1-9).
    /// If not specified or null, defaults to no compression.
    #[serde(default)]
    pub compression_level: Option<u8>,
}

type EventFrameNumberType = i32;
type EventIndexType = u64;
type EventTimeZeroType = f64;
type EventIdType = u32;
type EventTimeOffsetType = f32;
type TotalCountsType = u64;

#[derive(Debug)]
pub struct NXeventdata {
    // run_start_time_since_epoch: Duration,
    // run_stop_time_since_epoch: Option<Duration>,
    frame_tracker: RunFrameTracker,
    current_event_index: u64,
    current_event_frame_number: i32,
    event_frame_number: AppendableDataset1D<EventFrameNumberType>,
    event_index: AppendableDataset1D<EventIndexType>,
    event_time_zero: AppendableDataset1D<EventTimeZeroType>,
    event_id: AppendableDataset1D<EventIdType>,
    event_time_offset: AppendableDataset1D<EventTimeOffsetType>,
    total_counts: AppendableDataset1D<TotalCountsType>,
}

impl NXeventdata {
    fn write_frame(&mut self, frame: PartialFrame) -> Result<(), WriterModuleError> {
        self.event_index.append_value(self.current_event_index)?;
        self.current_event_index += frame.events_len() as u64;

        self.event_frame_number
            .append_value(self.current_event_frame_number)?;
        self.current_event_frame_number += 1;

        self.event_time_zero.append_value(
            (frame.reference_time() - self.frame_tracker.run_start_time()).as_secs_f64(),
        )?;

        let new_event_ids = frame
            .event_ids()
            .iter()
            .map(|&id| id.try_into().unwrap_or(0))
            .collect::<Vec<_>>();
        self.event_id.append_slice(&new_event_ids)?;

        let new_event_time_offsets = frame
            .event_time_offsets()
            .iter()
            .map(|&offset| offset as f32 / 1000.0)
            .collect::<Vec<_>>();
        self.event_time_offset
            .append_slice(&new_event_time_offsets)?;
        Ok(())
    }
}

impl WriterModule for NXeventdata {
    fn on_message(
        &mut self,
        meta: &KafkaMessageMeta,
        message: &DeserializedMessage,
    ) -> Result<(), WriterModuleError> {
        match message {
            DeserializedMessage::PulseMetadataPu00(msg) => {
                if let Some(complete_frame) = self.frame_tracker.on_pu00(meta, msg)? {
                    self.write_frame(complete_frame)?;
                }
            }
            DeserializedMessage::EventDataEv44(msg) => {
                self.frame_tracker.on_ev44(meta, msg)?;
            }
            DeserializedMessage::VetoesVc00(msg) => {
                self.frame_tracker.on_vc00(meta, msg)?;
            }
            _ => {
                debug!(
                    "nxevent_data writer got message unrecognised schema (topic={}, partition={}, offset={})",
                    meta.topic, meta.partition, meta.offset
                )
            }
        }
        Ok(())
    }

    fn on_run_stop(
        &mut self,
        _meta: &KafkaMessageMeta,
        message: &RunStop,
    ) -> Result<(), WriterModuleError> {
        self.frame_tracker
            .set_stop_time(Duration::from_millis(message.stop_time()));
        Ok(())
    }

    fn flush(&mut self, is_run_end: bool) -> Result<(), WriterModuleError> {
        if is_run_end {
            for frame in self.frame_tracker.clear() {
                self.write_frame(frame)?;
            }
        }
        self.total_counts
            .overwrite_with_slice(&[self.current_event_index])?;
        Ok(())
    }
}

impl WriterModuleSpec for NXeventdata {
    type Config = NXeventdataConfig;

    const NAME: &'static str = "NXevent_data";

    fn create(
        group: hdf5::Group,
        run_start_parameters: &RunStartParameters,
        config: Self::Config,
    ) -> Result<WriterModuleCreateResult<Self>, WriterModuleCreationError> {
        let subscriptions = vec![
            Subscription::new(config.topic.to_owned(), SubscriptionKey::All),
            Subscription::new(config.veto_config_topic.to_owned(), SubscriptionKey::All),
        ];

        let event_frame_number = AppendableDataset1D::create_dataset(
            &group,
            "event_frame_number",
            4 * 1024,
            config.compression_level,
        )?;
        let event_index = AppendableDataset1D::create_dataset(
            &group,
            "event_index",
            4 * 1024,
            config.compression_level,
        )?;
        let event_time_zero = AppendableDataset1D::create_dataset(
            &group,
            "event_time_zero",
            4 * 1024,
            config.compression_level,
        )?;
        let event_id = AppendableDataset1D::create_dataset(
            &group,
            "event_id",
            4 * 1024,
            config.compression_level,
        )?;
        let event_time_offset = AppendableDataset1D::create_dataset(
            &group,
            "event_time_offset",
            4 * 1024,
            config.compression_level,
        )?;
        let total_counts = AppendableDataset1D::create_dataset(&group, "total_counts", 1, None)?;

        add_simple_string_attribute(event_time_offset.raw_dataset(), "units", "microsecond")?;
        add_simple_string_attribute(event_time_zero.raw_dataset(), "units", "second")?;

        if let Some(start_time) = run_start_parameters.start_time_as_iso8601() {
            add_simple_string_attribute(event_time_zero.raw_dataset(), "offset", &start_time)?;
        } else {
            warn!(
                "Start time could not be formatted as ISO8601; skipping writing start time attribute"
            )
        }

        let module = NXeventdata {
            frame_tracker: RunFrameTracker::new(
                Duration::from_millis(run_start_parameters.start_time_ms),
                run_start_parameters.stop_time_ms.map(Duration::from_millis),
                config.initial_enabled_vetoes,
            ),
            current_event_index: 0,
            current_event_frame_number: 0,
            event_frame_number,
            event_index,
            event_id,
            event_time_zero,
            event_time_offset,
            total_counts,
        };

        Ok(WriterModuleCreateResult {
            module,
            subscriptions,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hdf::file_creator::FileCreator;
    use crate::messages::fake::{make_ev44, make_pu00};
    use hdf5::H5Type;
    use hdf5::types::VarLenAscii;
    use isis_streaming_data_types::deserialize_message;
    use ndarray::Array1;

    const GROUP: &str = "test_group";
    const TOPIC: &str = "test_topic";
    const VETO_CONFIG_TOPIC: &str = "test_vetoConfig";

    const RUN_DURATION_MS: u64 = 1_000_000;
    const RUN_START_MS: u64 = 1793876411456;
    const RUN_START_NS: u64 = RUN_START_MS * 1_000_000;
    const RUN_STOP_MS: u64 = RUN_START_MS + RUN_DURATION_MS;
    const RUN_STOP_NS: u64 = RUN_STOP_MS * 1_000_000;

    fn make_basic_module(
        start_time_ms: u64,
        stop_time_ms: u64,
    ) -> (hdf5::File, WriterModuleCreateResult<NXeventdata>) {
        let file = FileCreator::Memory.create_file("unittest").unwrap();
        let group = file.create_group(GROUP).unwrap();

        let create_result = NXeventdata::create(
            group,
            &RunStartParameters {
                instrument_name: "GREATINSTRUMENT".to_owned(),
                start_time_ms,
                stop_time_ms: Some(stop_time_ms),
                ..Default::default()
            },
            NXeventdataConfig {
                topic: TOPIC.to_owned(),
                veto_config_topic: VETO_CONFIG_TOPIC.to_owned(),
                initial_enabled_vetoes: 0,
                compression_level: None,
            },
        )
        .unwrap();

        (file, create_result)
    }

    fn read_total_events(file: &hdf5::File) -> TotalCountsType {
        file.group(GROUP)
            .unwrap()
            .dataset("total_counts")
            .unwrap()
            .read_slice_1d(0..1)
            .unwrap()[0]
    }

    fn read_array<T: H5Type>(file: &hdf5::File, dataset_name: &str) -> Array1<T> {
        file.group(GROUP)
            .unwrap()
            .dataset(dataset_name)
            .unwrap()
            .read_slice_1d::<T, _>(..)
            .unwrap()
    }

    fn read_string_attr(file: &hdf5::File, dataset_name: &str, attr_name: &str) -> String {
        file.group(GROUP)
            .unwrap()
            .dataset(dataset_name)
            .unwrap()
            .attr(attr_name)
            .unwrap()
            .read_scalar::<VarLenAscii>()
            .unwrap()
            .to_string()
    }

    fn send_messages(module: &mut NXeventdata, messages: impl Iterator<Item = (i32, Vec<u8>)>) {
        for (partition, message) in messages.into_iter() {
            module
                .on_message(
                    &KafkaMessageMeta {
                        topic: TOPIC,
                        offset: 0,
                        partition,
                        key: None,
                        timestamp: Some(0),
                    },
                    &deserialize_message(&message).unwrap(),
                )
                .unwrap();
        }
        module.flush(true).unwrap();
    }

    #[test]
    fn test_no_events_written() {
        let (file, mut create_result) = make_basic_module(RUN_START_MS, RUN_STOP_MS);
        create_result.module.flush(true).unwrap();

        assert_eq!(
            read_array::<EventFrameNumberType>(&file, "event_frame_number").len(),
            0
        );
        assert_eq!(read_array::<EventIdType>(&file, "event_id").len(), 0);
        assert_eq!(read_array::<EventIndexType>(&file, "event_index").len(), 0);
        assert_eq!(
            read_array::<EventTimeOffsetType>(&file, "event_time_offset").len(),
            0
        );
        assert_eq!(
            read_array::<EventTimeZeroType>(&file, "event_time_zero").len(),
            0
        );
        assert_eq!(read_total_events(&file), 0);

        assert_eq!(
            read_string_attr(&file, "event_time_zero", "offset"),
            "2026-11-05T11:00:11.456Z"
        );
        assert_eq!(
            read_string_attr(&file, "event_time_zero", "units"),
            "second"
        );
        assert_eq!(
            read_string_attr(&file, "event_time_offset", "units"),
            "microsecond"
        );
    }

    #[test]
    fn test_one_frame() {
        let messages = [
            (
                0,
                make_pu00(
                    (RUN_START_NS + 10).try_into().unwrap(),
                    Some(0),
                    Some(0xFFFFFFFF),
                    Some(0.0),
                ),
            ),
            (
                0,
                make_ev44(
                    (RUN_START_NS + 10).try_into().unwrap(),
                    &[50_000, 100_000],
                    &[1, 2],
                ),
            ),
        ];
        let (file, mut create_result) = make_basic_module(RUN_START_MS, RUN_STOP_MS);
        send_messages(&mut create_result.module, messages.into_iter());

        assert_eq!(
            read_array::<EventFrameNumberType>(&file, "event_frame_number")
                .as_slice()
                .unwrap(),
            &[0]
        );
        assert_eq!(
            read_array::<EventIdType>(&file, "event_id")
                .as_slice()
                .unwrap(),
            &[1, 2]
        );
        assert_eq!(
            read_array::<EventIndexType>(&file, "event_index")
                .as_slice()
                .unwrap(),
            &[0]
        );
        assert_eq!(
            read_array::<EventTimeOffsetType>(&file, "event_time_offset")
                .as_slice()
                .unwrap(),
            &[50., 100.]
        );
        assert_eq!(
            read_array::<EventTimeZeroType>(&file, "event_time_zero")
                .as_slice()
                .unwrap(),
            &[10. / 1_000_000_000.]
        );
        assert_eq!(read_total_events(&file), 2);
    }

    #[test]
    fn test_multiple_frames() {
        let messages = [
            (
                0,
                make_pu00(
                    (RUN_START_NS + 10).try_into().unwrap(),
                    Some(0),
                    Some(0xFFFFFFFF),
                    Some(0.0),
                ),
            ),
            (
                1,
                make_pu00(
                    (RUN_START_NS + 20).try_into().unwrap(),
                    Some(0),
                    Some(0xFFFFFFFF),
                    Some(0.0),
                ),
            ),
            (
                0,
                make_ev44(
                    (RUN_START_NS + 10).try_into().unwrap(),
                    &[50_000, 100_000],
                    &[1, 2],
                ),
            ),
            (
                1,
                make_ev44(
                    (RUN_START_NS + 20).try_into().unwrap(),
                    &[150_000, 200_000],
                    &[3, 4],
                ),
            ),
        ];
        let (file, mut create_result) = make_basic_module(RUN_START_MS, RUN_STOP_MS);
        send_messages(&mut create_result.module, messages.into_iter());

        assert_eq!(
            read_array::<EventFrameNumberType>(&file, "event_frame_number").len(),
            2
        );
        assert_eq!(read_array::<EventIdType>(&file, "event_id").len(), 4);
        assert_eq!(
            read_array::<EventIndexType>(&file, "event_index")
                .as_slice()
                .unwrap(),
            &[0, 2]
        );
        assert_eq!(
            read_array::<EventTimeOffsetType>(&file, "event_time_offset").len(),
            4
        );
        assert_eq!(
            read_array::<EventTimeZeroType>(&file, "event_time_zero").len(),
            2
        );
        assert_eq!(read_total_events(&file), 4);
    }

    #[test]
    fn test_frame_before_run_not_written() {
        let messages = [
            (
                0,
                make_pu00(
                    (RUN_START_NS - 1).try_into().unwrap(),
                    Some(0),
                    Some(0xFFFFFFFF),
                    Some(0.0),
                ),
            ),
            (
                0,
                make_ev44(
                    (RUN_START_NS - 1).try_into().unwrap(),
                    &[50_000, 100_000],
                    &[1, 2],
                ),
            ),
        ];
        let (file, mut create_result) = make_basic_module(RUN_START_MS, RUN_STOP_MS);
        send_messages(&mut create_result.module, messages.into_iter());

        assert_eq!(
            read_array::<EventFrameNumberType>(&file, "event_frame_number").len(),
            0
        );
        assert_eq!(read_array::<EventIdType>(&file, "event_id").len(), 0);
        assert_eq!(read_array::<EventIndexType>(&file, "event_index").len(), 0);
        assert_eq!(
            read_array::<EventTimeOffsetType>(&file, "event_time_offset").len(),
            0
        );
        assert_eq!(
            read_array::<EventTimeZeroType>(&file, "event_time_zero").len(),
            0
        );
        assert_eq!(read_total_events(&file), 0);
    }

    #[test]
    fn test_frame_after_run_not_written() {
        let messages = [
            (
                0,
                make_pu00(
                    (RUN_STOP_NS + 1).try_into().unwrap(),
                    Some(0),
                    Some(0xFFFFFFFF),
                    Some(0.0),
                ),
            ),
            (
                0,
                make_ev44(
                    (RUN_STOP_NS + 1).try_into().unwrap(),
                    &[50_000, 100_000],
                    &[1, 2],
                ),
            ),
        ];
        let (file, mut create_result) = make_basic_module(RUN_START_MS, RUN_STOP_MS);
        send_messages(&mut create_result.module, messages.into_iter());

        assert_eq!(
            read_array::<EventFrameNumberType>(&file, "event_frame_number").len(),
            0
        );
        assert_eq!(read_array::<EventIdType>(&file, "event_id").len(), 0);
        assert_eq!(read_array::<EventIndexType>(&file, "event_index").len(), 0);
        assert_eq!(
            read_array::<EventTimeOffsetType>(&file, "event_time_offset").len(),
            0
        );
        assert_eq!(
            read_array::<EventTimeZeroType>(&file, "event_time_zero").len(),
            0
        );
        assert_eq!(read_total_events(&file), 0);
    }

    #[test]
    fn test_frame_with_no_events() {
        let messages = [(
            0,
            make_pu00(
                (RUN_START_NS + 1).try_into().unwrap(),
                Some(0),
                Some(0xFFFFFFFF),
                Some(0.0),
            ),
        )];
        let (file, mut create_result) = make_basic_module(RUN_START_MS, RUN_STOP_MS);
        send_messages(&mut create_result.module, messages.into_iter());

        assert_eq!(
            read_array::<EventFrameNumberType>(&file, "event_frame_number").len(),
            1
        );
        assert_eq!(read_array::<EventIdType>(&file, "event_id").len(), 0);
        assert_eq!(read_array::<EventIndexType>(&file, "event_index").len(), 1);
        assert_eq!(
            read_array::<EventTimeOffsetType>(&file, "event_time_offset").len(),
            0
        );
        assert_eq!(
            read_array::<EventTimeZeroType>(&file, "event_time_zero").len(),
            1
        );
        assert_eq!(read_total_events(&file), 0);
    }

    #[test]
    fn test_frame_with_empty_ev44() {
        let messages = [
            (
                0,
                make_pu00(
                    (RUN_START_NS + 1).try_into().unwrap(),
                    Some(0),
                    Some(0xFFFFFFFF),
                    Some(0.0),
                ),
            ),
            (
                0,
                make_ev44((RUN_START_NS + 1).try_into().unwrap(), &[], &[]),
            ),
        ];
        let (file, mut create_result) = make_basic_module(RUN_START_MS, RUN_STOP_MS);
        send_messages(&mut create_result.module, messages.into_iter());

        assert_eq!(
            read_array::<EventFrameNumberType>(&file, "event_frame_number").len(),
            1
        );
        assert_eq!(read_array::<EventIdType>(&file, "event_id").len(), 0);
        assert_eq!(read_array::<EventIndexType>(&file, "event_index").len(), 1);
        assert_eq!(
            read_array::<EventTimeOffsetType>(&file, "event_time_offset").len(),
            0
        );
        assert_eq!(
            read_array::<EventTimeZeroType>(&file, "event_time_zero").len(),
            1
        );
        assert_eq!(read_total_events(&file), 0);
    }
}
