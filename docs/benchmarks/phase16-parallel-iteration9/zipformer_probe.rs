use sherpa_onnx::{OnlineRecognizer, OnlineRecognizerConfig};
use std::{env, fs};

fn main() {
    let args: Vec<_> = env::args().collect();
    let root = &args[1];
    let mut config = OnlineRecognizerConfig::default();
    config.model_config.transducer.encoder =
        Some(format!("{root}/encoder-epoch-99-avg-1.int8.onnx"));
    config.model_config.transducer.decoder =
        Some(format!("{root}/decoder-epoch-99-avg-1.onnx"));
    config.model_config.transducer.joiner =
        Some(format!("{root}/joiner-epoch-99-avg-1.int8.onnx"));
    config.model_config.tokens = Some(format!("{root}/tokens.txt"));
    config.model_config.model_type = Some("zipformer".into());
    config.model_config.num_threads = 2;
    config.decoding_method = Some("greedy_search".into());
    config.enable_endpoint = false;
    let recognizer = OnlineRecognizer::create(&config).unwrap();
    for wav in &args[2..] {
        let file = fs::read(wav).unwrap();
        let mut samples: Vec<_> = file[44..]
            .chunks_exact(2)
            .map(|chunk| f32::from(i16::from_le_bytes([chunk[0], chunk[1]])) / 32768.0)
            .collect();
        samples.extend([0.0; 12_800]);
        print!("{wav}");
        for n in [320, 1_600, samples.len()] {
            let stream = recognizer.create_stream();
            for chunk in samples.chunks(n) {
                stream.accept_waveform(16000, chunk);
                while recognizer.is_ready(&stream) {
                    recognizer.decode(&stream);
                }
            }
            stream.input_finished();
            while recognizer.is_ready(&stream) {
                recognizer.decode(&stream);
            }
            print!(" {n}:{:?}", recognizer.get_result(&stream).unwrap().text);
        }
        println!();
    }
}
