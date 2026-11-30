package exsim.gateway;

import exsim.protocol.ShardMap;
import exsim.risk.RiskBook;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;

/**
 * Everything a connection handler needs. {@code ownership} and {@code riskClient} may be
 * null (single-gateway setups and tests): every account is then owned locally and risk
 * starts empty.
 */
record GatewayContext(ConcurrentMap<Long, Session> sessions, OrderLog orderLog, Delivery delivery, ShardMap shardMap,
                      RiskBook risk, AccountOwnership ownership, RiskSnapshotClient riskClient, GatewayMetrics metrics,
                      Executor logonExecutor, long ownershipWaitMillis, long maxOutstanding) {
}
