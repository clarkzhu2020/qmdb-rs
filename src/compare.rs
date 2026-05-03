use crate::{QmdbError, Result};

#[derive(Debug, Clone, PartialEq)]
pub struct EngineBenchmarkRow {
    pub engine: String,
    pub import_secs: f64,
    pub txs_per_sec: f64,
    pub reads_per_sec: f64,
    pub checkpoint_ms: f64,
    pub backpressure_ms: f64,
    pub prepare_ms: f64,
    pub apply_ms: f64,
    pub maintenance_ms: f64,
    pub flush_ms: f64,
    pub backpressure_events: u64,
    pub flushes: u64,
    pub root_like: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EngineComparison {
    pub baseline: EngineBenchmarkRow,
    pub candidate: EngineBenchmarkRow,
}

impl EngineBenchmarkRow {
    pub fn csv_header() -> &'static str {
        "engine,import_secs,txs_per_sec,reads_per_sec,checkpoint_ms,backpressure_ms,prepare_ms,apply_ms,maintenance_ms,flush_ms,backpressure_events,flushes,root_like"
    }

    pub fn to_csv_line(&self) -> String {
        format!(
            "{},{:.3},{:.2},{:.2},{:.2},{:.2},{:.2},{:.2},{:.2},{:.2},{},{},{}",
            self.engine,
            self.import_secs,
            self.txs_per_sec,
            self.reads_per_sec,
            self.checkpoint_ms,
            self.backpressure_ms,
            self.prepare_ms,
            self.apply_ms,
            self.maintenance_ms,
            self.flush_ms,
            self.backpressure_events,
            self.flushes,
            self.root_like
        )
    }

    pub fn from_csv_line(line: &str) -> Result<Self> {
        let parts = line.split(',').map(str::trim).collect::<Vec<_>>();
        if parts.len() != 13 {
            return Err(QmdbError::Corruption("invalid benchmark csv row"));
        }

        Ok(Self {
            engine: parts[0].to_string(),
            import_secs: parse_f64(parts[1])?,
            txs_per_sec: parse_f64(parts[2])?,
            reads_per_sec: parse_f64(parts[3])?,
            checkpoint_ms: parse_f64(parts[4])?,
            backpressure_ms: parse_f64(parts[5])?,
            prepare_ms: parse_f64(parts[6])?,
            apply_ms: parse_f64(parts[7])?,
            maintenance_ms: parse_f64(parts[8])?,
            flush_ms: parse_f64(parts[9])?,
            backpressure_events: parse_u64(parts[10])?,
            flushes: parse_u64(parts[11])?,
            root_like: parts[12].to_string(),
        })
    }
}

impl EngineComparison {
    pub fn txs_per_sec_ratio(&self) -> f64 {
        ratio(self.candidate.txs_per_sec, self.baseline.txs_per_sec)
    }

    pub fn reads_per_sec_ratio(&self) -> f64 {
        ratio(self.candidate.reads_per_sec, self.baseline.reads_per_sec)
    }

    pub fn checkpoint_latency_ratio(&self) -> f64 {
        ratio(self.baseline.checkpoint_ms, self.candidate.checkpoint_ms)
    }

    pub fn to_markdown(&self) -> String {
        format!(
            "| Metric | {} | {} | Ratio |\n| --- | ---: | ---: | ---: |\n| tx/s | {:.2} | {:.2} | {:.2}x |\n| reads/s | {:.2} | {:.2} | {:.2}x |\n| checkpoint ms | {:.2} | {:.2} | {:.2}x |\n",
            self.baseline.engine,
            self.candidate.engine,
            self.baseline.txs_per_sec,
            self.candidate.txs_per_sec,
            self.txs_per_sec_ratio(),
            self.baseline.reads_per_sec,
            self.candidate.reads_per_sec,
            self.reads_per_sec_ratio(),
            self.baseline.checkpoint_ms,
            self.candidate.checkpoint_ms,
            self.checkpoint_latency_ratio(),
        )
    }
}

fn parse_f64(value: &str) -> Result<f64> {
    value
        .parse::<f64>()
        .map_err(|_| QmdbError::Corruption("invalid benchmark float"))
}

fn parse_u64(value: &str) -> Result<u64> {
    value
        .parse::<u64>()
        .map_err(|_| QmdbError::Corruption("invalid benchmark integer"))
}

fn ratio(left: f64, right: f64) -> f64 {
    if right == 0.0 {
        return 0.0;
    }
    left / right
}

#[cfg(test)]
mod tests {
    use super::{EngineBenchmarkRow, EngineComparison};
    use crate::Result;

    #[test]
    fn benchmark_row_roundtrips_csv() -> Result<()> {
        let row = EngineBenchmarkRow {
            engine: "QMDB".to_string(),
            import_secs: 1.2,
            txs_per_sec: 10.5,
            reads_per_sec: 99.0,
            checkpoint_ms: 12.0,
            backpressure_ms: 0.0,
            prepare_ms: 1.0,
            apply_ms: 9.0,
            maintenance_ms: 2.0,
            flush_ms: 0.0,
            backpressure_events: 0,
            flushes: 1,
            root_like: "abc".to_string(),
        };

        let parsed = EngineBenchmarkRow::from_csv_line(&row.to_csv_line())?;
        assert_eq!(parsed.engine, row.engine);
        assert_eq!(parsed.backpressure_events, row.backpressure_events);
        assert_eq!(parsed.flushes, row.flushes);
        Ok(())
    }

    #[test]
    fn comparison_formats_markdown_ratios() {
        let baseline = EngineBenchmarkRow {
            engine: "QMDB".to_string(),
            import_secs: 1.0,
            txs_per_sec: 20.0,
            reads_per_sec: 100.0,
            checkpoint_ms: 200.0,
            backpressure_ms: 0.0,
            prepare_ms: 1.0,
            apply_ms: 10.0,
            maintenance_ms: 2.0,
            flush_ms: 0.0,
            backpressure_events: 0,
            flushes: 0,
            root_like: "q".to_string(),
        };
        let candidate = EngineBenchmarkRow {
            engine: "RocksDB".to_string(),
            import_secs: 1.0,
            txs_per_sec: 10.0,
            reads_per_sec: 50.0,
            checkpoint_ms: 400.0,
            backpressure_ms: 0.0,
            prepare_ms: 0.0,
            apply_ms: 0.0,
            maintenance_ms: 0.0,
            flush_ms: 0.0,
            backpressure_events: 0,
            flushes: 0,
            root_like: "r".to_string(),
        };

        let comparison = EngineComparison { baseline, candidate };
        let markdown = comparison.to_markdown();
        assert!(markdown.contains("| tx/s |"));
        assert!(markdown.contains("0.50x"));
    }
}
