package cn.edu.tsinghua.iot.benchmark.source;

import cn.edu.tsinghua.iot.benchmark.conf.Constants;
import cn.edu.tsinghua.iot.benchmark.entity.Sensor;
import cn.edu.tsinghua.iot.benchmark.entity.enums.SensorType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;

public class CSVSchemaReader extends SchemaReader {

  private static final Logger LOGGER = LoggerFactory.getLogger(CSVSchemaReader.class);

  /**
   * get device schema based on file name and data set sensorType
   *
   * @return device schema list to register
   */
  @Override
  public Map<String, List<Sensor>> getDeviceSchemaList() {
    Path path = Paths.get(config.getFILE_PATH(), Constants.SCHEMA_PATH);
    Map<String, List<Sensor>> result = new LinkedHashMap<>();
    try {
      List<String> schemaLines = Files.readAllLines(path);
      for (String lineText : schemaLines) {
        String schemaLine = lineText.trim();
        if (schemaLine.isEmpty()) {
          continue;
        }
        String[] line = schemaLine.split("\\s+");
        if (line.length != 3) {
          throw new IllegalArgumentException("Expected device, sensor and type");
        }
        Sensor sensor = new Sensor(line[1], SensorType.getType(Integer.parseInt(line[2])));
        result.computeIfAbsent(line[0], device -> new ArrayList<>()).add(sensor);
      }
    } catch (IOException | RuntimeException e) {
      throw new IllegalArgumentException("Cannot read dataset schema " + path, e);
    }
    return result;
  }

  @Override
  public boolean checkDataSet() {
    Path path = Paths.get(config.getFILE_PATH(), Constants.INFO_PATH);
    if (!Files.exists(path) || !Files.isRegularFile(path)) {
      return false;
    }
    try {
      Map<String, String> saved = readMetadata(Files.readAllLines(path));
      Map<String, String> expected = readMetadata(Arrays.asList(config.toInfoText().split("\n")));
      saved.putIfAbsent("NULL_RATIO", "0.0");
      for (Map.Entry<String, String> entry : expected.entrySet()) {
        if (!Objects.equals(saved.get(entry.getKey()), entry.getValue())) {
          LOGGER.error("Dataset configuration differs for {} in {}", entry.getKey(), path);
          return false;
        }
      }
      return true;
    } catch (IOException | IllegalArgumentException e) {
      LOGGER.error("Cannot read dataset configuration {}", path, e);
      return false;
    }
  }

  private Map<String, String> readMetadata(List<String> lines) {
    Map<String, String> metadata = new HashMap<>();
    for (String line : lines) {
      int separator = line.indexOf('=');
      if (separator <= 0
          || metadata.putIfAbsent(line.substring(0, separator), line.substring(separator + 1))
              != null) {
        throw new IllegalArgumentException("Malformed or repeated dataset metadata key");
      }
    }
    return metadata;
  }
}
