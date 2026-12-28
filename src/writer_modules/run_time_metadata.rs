//! Writer module for run duration datasets.
//!
//! This module adds the following datasets to it's parent group:
//! - `start_time`
//! - `end_time`
//! - `collection_time`
//! - `duration`
//!
//! ## Configuration
//!
//! This module currently accepts no configuration properties.

use crate::hdf::attr::add_simple_string_attribute;
use crate::hdf::traits::Hdf5ErrorContext;
use crate::run_writer::run_start_parameters::RunStartParameters;
use crate::stream::traits::KafkaMessageMeta;
use crate::writer_module::{
    WriterModule, WriterModuleCreateResult, WriterModuleCreationError, WriterModuleError,
    WriterModuleSpec,
};
use chrono::{DateTime, Utc};
use hdf5::Dataset;
use hdf5::types::VarLenAscii;
use isis_streaming_data_types::DeserializedMessage;
use isis_streaming_data_types::flatbuffers_generated::run_stop_6s4t::RunStop;
use log::warn;
use serde::Deserialize;
use std::time::{SystemTime, UNIX_EPOCH};

type CollectionTimeType = f32;
type DurationType = f32;

#[derive(Debug)]
pub struct RunTimeMetadata {
    start_time_ms: u64,
    stop_time_ms: Option<u64>,
    start_time_dataset: Dataset,
    end_time_dataset: Dataset,
    duration_dataset: Dataset,
    collection_time_dataset: Dataset,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunTimeMetadataConfig {}

impl WriterModule for RunTimeMetadata {
    fn on_message(
        &mut self,
        _meta: &KafkaMessageMeta,
        _message: &DeserializedMessage,
    ) -> Result<(), WriterModuleError> {
        Ok(())
    }

    fn on_run_stop(
        &mut self,
        _meta: &KafkaMessageMeta,
        message: &RunStop,
    ) -> Result<(), WriterModuleError> {
        self.stop_time_ms = Some(message.stop_time());
        Ok(())
    }

    fn flush(&mut self, _is_run_end: bool) -> Result<(), WriterModuleError> {
        write_timestamp_to_dataset(&self.start_time_dataset, self.start_time_ms)?;
        let mut stop_time_ms = match self.stop_time_ms {
            Some(t) => t,
            None => {
                // If we don't have a stop time configured (e.g. we're flushing mid-run without
                // having received a stop yet), then the best guess at the stop time is "now".
                SystemTime::now().duration_since(UNIX_EPOCH).map_err(|e| WriterModuleError::Fatal {
                    cause: Box::new(e),
                    context: "current system time cannot be expressed as a duration since UNIX epoch"
                })?.as_millis().try_into().map_err(|e| {
                        WriterModuleError::Fatal {
                            cause: Box::new(e),
                            context: "current system time cannot be expressed as u64 milliseconds since UNIX epoch"
                        }
                    })?
            }
        };

        if stop_time_ms < self.start_time_ms {
            warn!("Stop time is earlier than start time; setting stop = start");
            stop_time_ms = self.start_time_ms;
        }

        write_timestamp_to_dataset(&self.end_time_dataset, stop_time_ms)?;

        // TODO: `collection_time` is not written correctly at the moment: it should
        //       exclude paused and runcontrol'd time, rather than simply the difference between
        //       start and end time (according to the NeXus standard).
        //       ISISICP also applies this definition to `duration`, so for backwards compatibility
        //       we will need to do the same for the duration dataset.
        let duration = (stop_time_ms - self.start_time_ms) as DurationType / 1000.;
        self.duration_dataset
            .write_slice(&[duration], ..)
            .err_dataset(&self.duration_dataset)?;

        let collection_time = (stop_time_ms - self.start_time_ms) as CollectionTimeType / 1000.;
        self.collection_time_dataset
            .write_slice(&[collection_time], ..)
            .err_dataset(&self.collection_time_dataset)?;

        Ok(())
    }
}

fn write_timestamp_to_dataset(dataset: &Dataset, timestamp: u64) -> Result<(), WriterModuleError> {
    let timestamp: i64 = timestamp.try_into().unwrap_or(i64::MAX);
    let dt = DateTime::from_timestamp_millis(timestamp).unwrap_or(DateTime::<Utc>::MAX_UTC);
    let iso8601 = format!("{}", dt.format("%Y-%m-%dT%H:%M:%S%.3fZ"));

    dataset
        .write_slice(
            &[VarLenAscii::from_ascii(&iso8601).err_dataset(dataset)?],
            ..,
        )
        .err_dataset(dataset)?;
    Ok(())
}

impl WriterModuleSpec for RunTimeMetadata {
    type Config = RunTimeMetadataConfig;

    const NAME: &'static str = "RunTimeMetadata";

    fn create(
        group: hdf5::Group,
        run_start_parameters: &RunStartParameters,
        _config: Self::Config,
    ) -> Result<WriterModuleCreateResult<Self>, WriterModuleCreationError> {
        let start_time_dataset = group
            .new_dataset::<VarLenAscii>()
            .shape((1,))
            .create("start_time")
            .err_parent_dataset(&group, "start_time")?;

        add_simple_string_attribute(&start_time_dataset, "units", "ISO8601")?;

        let end_time_dataset = group
            .new_dataset::<VarLenAscii>()
            .shape((1,))
            .create("end_time")
            .err_parent_dataset(&group, "end_time")?;

        add_simple_string_attribute(&end_time_dataset, "units", "ISO8601")?;

        write_timestamp_to_dataset(&start_time_dataset, run_start_parameters.start_time_ms)?;
        write_timestamp_to_dataset(
            &end_time_dataset,
            run_start_parameters.stop_time_ms.unwrap_or(u64::MAX),
        )?;

        let duration_dataset = group
            .new_dataset::<DurationType>()
            .shape((1,))
            .create("duration")
            .err_parent_dataset(&group, "duration")?;

        duration_dataset
            .write_slice(&[0.], ..)
            .err_dataset(&duration_dataset)?;

        add_simple_string_attribute(&duration_dataset, "units", "second")?;

        let collection_time_dataset = group
            .new_dataset::<CollectionTimeType>()
            .shape((1,))
            .create("collection_time")
            .err_parent_dataset(&group, "collection_time")?;

        collection_time_dataset
            .write_slice(&[0.], ..)
            .err_dataset(&collection_time_dataset)?;

        add_simple_string_attribute(&collection_time_dataset, "units", "second")?;

        let module = RunTimeMetadata {
            start_time_ms: run_start_parameters.start_time_ms,
            stop_time_ms: run_start_parameters.stop_time_ms,
            start_time_dataset,
            end_time_dataset,
            duration_dataset,
            collection_time_dataset,
        };

        let subscriptions = vec![];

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
    use crate::messages::fake::make_6s4t;
    use hdf5::File;
    use isis_streaming_data_types::deserialize_message;

    const GROUP: &str = "test_group";

    fn make_module(
        start_time_ms: u64,
        stop_time_ms: Option<u64>,
    ) -> (hdf5::File, WriterModuleCreateResult<RunTimeMetadata>) {
        let file = FileCreator::Memory.create_file("unittest").unwrap();
        let group = file.create_group(GROUP).unwrap();

        let create_result = RunTimeMetadata::create(
            group,
            &RunStartParameters {
                instrument_name: "GREATINSTRUMENT".to_string(),
                start_time_ms,
                stop_time_ms,
                ..Default::default()
            },
            RunTimeMetadataConfig {},
        )
        .unwrap();

        (file, create_result)
    }

    fn assert_start_time(file: &File, value: &str) {
        assert_eq!(
            file.group(GROUP)
                .unwrap()
                .dataset("start_time")
                .unwrap()
                .read_slice_1d::<VarLenAscii, _>(0..1)
                .unwrap()[0]
                .as_str(),
            value
        );
    }

    fn assert_end_time(file: &File, value: &str) {
        assert_eq!(
            file.group(GROUP)
                .unwrap()
                .dataset("end_time")
                .unwrap()
                .read_slice_1d::<VarLenAscii, _>(0..1)
                .unwrap()[0]
                .as_str(),
            value
        );
    }

    fn assert_collection_time_close(file: &File, expected: CollectionTimeType) {
        assert!(
            (file
                .group(GROUP)
                .unwrap()
                .dataset("collection_time")
                .unwrap()
                .read_slice_1d::<CollectionTimeType, _>(0..1)
                .unwrap()[0]
                - expected)
                .abs()
                < 0.001
        );
    }

    fn assert_duration_close(file: &File, expected: DurationType) {
        assert!(
            (file
                .group(GROUP)
                .unwrap()
                .dataset("duration")
                .unwrap()
                .read_slice_1d::<DurationType, _>(0..1)
                .unwrap()[0]
                - expected)
                .abs()
                < 0.001
        );
    }

    #[test]
    fn test_times_written_correctly_for_run_stop_in_start_message() {
        let start_time_ms = 1794913635123;
        let end_time_ms = 1794913640456;
        let duration_s = (end_time_ms - start_time_ms) as f32 / 1000.0;

        let (file, mut create_result) = make_module(start_time_ms, Some(end_time_ms));
        create_result.module.flush(true).unwrap();

        assert_start_time(&file, "2026-11-17T11:07:15.123Z");
        assert_end_time(&file, "2026-11-17T11:07:20.456Z");

        assert_collection_time_close(&file, duration_s);
        assert_duration_close(&file, duration_s);
    }

    #[test]
    fn test_times_written_correctly_for_run_stop_in_stop_message() {
        let start_time_ms = 1794913635123;
        let end_time_ms = 1794913640456;
        let duration_s = (end_time_ms - start_time_ms) as f32 / 1000.0;

        let (file, mut create_result) = make_module(start_time_ms, None);

        let run_stop_raw = make_6s4t(end_time_ms, "unittest");
        let run_stop = match deserialize_message(&run_stop_raw).unwrap() {
            DeserializedMessage::RunStop6s4t(run_stop) => run_stop,
            _ => panic!("deserialized to wrong message type"),
        };

        create_result
            .module
            .on_run_stop(
                &KafkaMessageMeta {
                    topic: "",
                    timestamp: None,
                    key: None,
                    partition: 0,
                    offset: 0,
                },
                &run_stop,
            )
            .unwrap();
        create_result.module.flush(true).unwrap();

        assert_start_time(&file, "2026-11-17T11:07:15.123Z");
        assert_end_time(&file, "2026-11-17T11:07:20.456Z");

        assert_collection_time_close(&file, duration_s);
        assert_duration_close(&file, duration_s);
    }

    #[test]
    fn test_start_time_written_with_no_run_stop() {
        let start_time_ms = 1794913635123;

        let (file, mut create_result) = make_module(start_time_ms, None);
        create_result.module.flush(true).unwrap();

        assert_start_time(&file, "2026-11-17T11:07:15.123Z");
    }
}
