/** 业务层用到的类型定义与常量。 */

export type NoticeStatus = 'active' | 'scheduled' | 'revoked';

/** notices 表一行。 */
export interface NoticeRow {
  id: string;
  seq: number;
  body: string;
  publish_at: number; // 代理受理发布的时刻（排序第二键）
  deliver_at: number; // 可投递时刻（排序第一键）
  expires_at: number; // 保留期截止 = deliver_at + retentionMs
  status: NoticeStatus;
}

/** 订阅状态。游标为投递序列的键元组，初值 (0,0,0) 表示最开头之前。 */
export interface SubRow {
  id: string;
  cur_deliver_at: number;
  cur_publish_at: number;
  cur_seq: number;
  pending_from_seq: number | null;
  pending_to_seq: number | null;
  pending_count: number | null;
  pending_to_deliver: number | null;
  pending_to_publish: number | null;
  created_at: number;
}

/** 对订阅者的投递结果。 */
export type DeliverResult =
  | { kind: 'empty' }
  | {
      kind: 'notice';
      id: string;
      seq: number;
      body: string;
      publishAt: number;
      deliverAt: number;
      expiresAt: number;
    }
  | {
      kind: 'gap';
      fromSeq: number;
      toSeq: number;
      count: number;
    };

/** 一次可取消的等待句柄，供服务层在连接断开/关停时立即释放等待资源。 */
export interface WaitHandle {
  /** 等待结果；被取消时以 { kind: 'empty' } 兑现。 */
  readonly result: Promise<DeliverResult>;
  /** 取消等待：清掉定时器与唤醒登记，result 立刻以 empty 兑现（幂等）。 */
  cancel(): void;
}

export interface PublishResult {
  id: string;
  seq: number;
  status: NoticeStatus;
  deliverAt: number;
  expiresAt: number;
}

export interface AdminNotice extends PublishResult {
  body: string;
  publishAt: number;
  reaped: boolean;
}
