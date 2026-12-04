package exp.q1;

/** 출력 버퍼에 들어가는 레코드 사본. */
public record LogLine(String key, String value, int partition, long offset, long timestamp) {}
