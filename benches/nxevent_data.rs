/// This benchmarks writes event data to an in-memory file; it only exercises the
/// NXevent_data writer module, and it's corresponding HDF5 write path (including chunking
/// and compression, but not disk write speed).
use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use isis_streaming_data_types::deserialize_message;
use kafka_file_writer::hdf::file_creator::FileCreator;
use kafka_file_writer::messages::fake::make_event_stream_messages;
use kafka_file_writer::run_writer::run_start_parameters::RunStartParameters;
use kafka_file_writer::stream::traits::KafkaMessageMeta;
use kafka_file_writer::writer_module::{WriterModule, WriterModuleSpec};
use kafka_file_writer::writer_modules::nxevent_data::{NXeventdata, NXeventdataConfig};
use std::hint::black_box;

fn benchmark_event_writing(c: &mut Criterion) {
    const NUM_FRAMES: i64 = 50;

    for num_events_per_frame in [0, 10, 1000, 100_000] {
        for event_compression in [false, true] {
            let messages = make_event_stream_messages(NUM_FRAMES, num_events_per_frame).unwrap();
            let n_bytes = messages.iter().map(|m| m.len()).sum::<usize>();

            let mut group = c.benchmark_group("event_writing");
            group.throughput(Throughput::ElementsAndBytes {
                elements: NUM_FRAMES as u64,
                bytes: n_bytes as u64,
            });

            group.bench_function(
                BenchmarkId::new(
                    "event_writing",
                    format!(
                        "{} events per frame ({})",
                        num_events_per_frame,
                        if event_compression {
                            "compressed"
                        } else {
                            "uncompressed"
                        }
                    ),
                ),
                |b| {
                    b.iter_batched(
                        || {
                            let file = FileCreator::Memory.create_file("benchmark").unwrap();
                            let group = file.create_group("bench").unwrap();

                            let create_result = NXeventdata::create(
                                group,
                                &RunStartParameters {
                                    instrument_name: "bench".to_string(),
                                    start_time_ms: 0,
                                    stop_time_ms: Some(u64::MAX),
                                    ..Default::default()
                                },
                                NXeventdataConfig {
                                    topic: "someTopic".to_owned(),
                                    veto_config_topic: "someVetoConfigTopic".to_owned(),
                                    initial_enabled_vetoes: 0,
                                    compression_level: if event_compression {
                                        Some(1)
                                    } else {
                                        None
                                    },
                                },
                            )
                            .unwrap();

                            create_result.module
                        },
                        |mut module| {
                            messages.iter().for_each(|msg| {
                                let meta = KafkaMessageMeta {
                                    topic: "",
                                    timestamp: Some(1),
                                    offset: 0,
                                    partition: 0,
                                    key: None,
                                };
                                let deserialized = deserialize_message(&black_box(msg)).unwrap();
                                module.on_message(&black_box(meta), &deserialized).unwrap();
                            });
                            module.flush(true).unwrap();
                            module
                        },
                        BatchSize::LargeInput,
                    )
                },
            );
        }
    }
}

criterion_group! {
    benches,
    benchmark_event_writing
}
criterion_main!(benches);
