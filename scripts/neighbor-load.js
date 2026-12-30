// 이웃 부하: 초당 RATE 건 고정 도착률, DURATION 동안. 1초 p99 는 CSV 원자료로 다시 계산한다.
import http from 'k6/http';
export const options = {
  discardResponseBodies: true,
  scenarios: {
    neighbor: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE || 50), timeUnit: '1s',
      duration: __ENV.DURATION || '60s',
      preAllocatedVUs: 20, maxVUs: 100,
    },
  },
};
export default function () {
  http.get(__ENV.TARGET, { timeout: '5s' });
}
