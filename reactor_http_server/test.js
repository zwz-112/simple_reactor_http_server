import http from 'k6/http';
import exec from 'k6/execution';
import { check, sleep } from 'k6';
import { Counter } from 'k6/metrics';

// 网络层失败
const networkErrors = new Counter('network_errors');

// 客户端地址或端口分配失败
const addressErrors = new Counter('address_errors');

// 请求超时
const timeoutErrors = new Counter('timeout_errors');

// HTTP 非200响应
const httpErrors = new Counter('http_errors');

const targetVUs = Number(__ENV.TARGET_VUS || 10000);
if (!Number.isSafeInteger(targetVUs) || targetVUs < 1) {
  throw new Error('TARGET_VUS 必须为正整数');
}

export const options = {
  stages: [
    { duration: '30s', target: targetVUs },
    { duration: '90s', target: targetVUs },
    { duration: '30s', target: 0 },
  ],

  // 允许 TCP 连接复用
  noConnectionReuse: false,

  // 允许同一个 VU 跨迭代复用连接
  noVUConnectionReuse: false,

  thresholds: {
    http_req_duration: ['p(95)<50', 'p(99)<100'],
    http_req_failed: ['rate<0.001'],
    address_errors: ['count==0'],
    // 单独输出保持阶段指标。该阶段 QPS 用请求数除以 90 秒。
    'http_reqs{phase:steady}': ['count>0'],
    'http_req_duration{phase:steady}': ['p(99)>=0'],
    'http_req_failed{phase:steady}': ['rate>=0'],
  },

  summaryTrendStats: [
    'avg',
    'min',
    'med',
    'max',
    'p(90)',
    'p(95)',
    'p(99)',
    'p(99.9)',
    'p(99.99)',
  ],
};

const params = {
  headers: {
    Host: 'localhost:5005',
    Connection: 'keep-alive',
  },

  timeout: '3s',
};

const steadyParams = Object.assign({}, params, { tags: { phase: 'steady' } });

export default function () {
  const ms = exec.instance.currentTestRunDuration;
  const res = http.get(
    'http://127.0.0.2:5005/index.html',
    ms >= 30000 && ms < 120000 ? steadyParams : params
  );

  const error = res.error || '';

  // TCP、网络层错误
  networkErrors.add(res.status === 0 ? 1 : 0);

  // 临时端口或地址分配失败
  addressErrors.add(
    error.includes('cannot assign requested address')
      ? 1 : 0
  );

  // 超时错误
  timeoutErrors.add(
    error.includes('timeout') ? 1 : 0
  );

  // HTTP协议层错误
  httpErrors.add(
    res.status !== 0 && res.status !== 200
      ? 1 : 0
  );

  check(res, {
    '状态码是200': (r) => r.status === 200,

    '成功且响应时间小于100ms': (r) =>
      r.status === 200 &&
      r.timings.duration < 100,

    '响应体非空': (r) =>
      r.body && r.body.length > 0,
  });

  sleep(0.01);
}
