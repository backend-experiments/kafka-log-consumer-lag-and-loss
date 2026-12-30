package exp.consumer;

/** 출력 버퍼에 들어가는 레코드 사본. seq 는 로그 레코드 일련번호다. */
public record LogLine(long seq, String key, String value, int partition, long offset, long timestamp) {}
