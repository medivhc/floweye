# floweye 协调者总览
阶段0：W-01 设计（数据模型/采集协议/聚合存储/视图）→W-02 骨架。
阶段1：W-10 节点 agent（tracekit 读取+流式上报）；W-11 聚合服务（时序存储、查询 API）；W-12 Web 视图（实时图表）；W-13 告警规则；W-14 nexus 发布对接；W-15 e2e+性能。
D1：Go+仅 stdlib+tracekit 复用；D2：存储 SQLite+WAL 起步；D3：视图纯静态+JSON（可发布到锚点 page-dir）。
