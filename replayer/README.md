# Replayer

Replay a historical dataset provided via CSV files

Run:

```bash
sbt -Dreplayer.inputDir=/tmp/dataset -Dreplayer.outputDir=/tmp/output "run"
```

Caution: numbering of output files always starts with 1, so clean the inputDir or you'll have overwrites