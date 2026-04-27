# PaiSmart 项目经历逐条拆解

本文档基于当前仓库实际代码，对简历中的 6 条职责描述逐条拆解，目标不是“泛泛解释技术栈”，而是帮助你把下面几件事讲清楚：

1. 这条职责在项目里对应哪条真实业务链路。
2. 关键流程是怎么走的。
3. 核心代码在哪。
4. 设计动机是什么。
5. 面试官最可能追问什么。
6. 哪些地方你必须说得严谨，不能被代码细节反问住。

---

## 一、先给面试官的整体架构图

这个项目可以拆成两条主链路：

### 1. 文档入库链路

`前端切片上传 -> UploadController -> UploadService -> MinIO/Redis/MySQL -> merge -> Kafka -> FileProcessingConsumer -> ParseService -> VectorizationService -> Elasticsearch`

### 2. 问答链路

`前端 WebSocket -> ChatWebSocketHandler -> ChatHandler -> HybridSearchService -> LlmProviderRouter -> WebSocket 流式返回`

面试时一定先把这两条主链讲出来，因为你简历上的 6 条职责，本质上都围绕这两条链展开。

---

## 二、职责 1：负责文件上传与异步处理链路设计，基于 Kafka 解耦“上传、解析、向量化、索引”流程，提升文档入库稳定性与系统吞吐能力

### 2.1 这句话在代码里到底对应什么

这句话的大方向是对的，但要说得更严谨：

- Kafka **并不参与每一个分片上传**。
- Kafka 解耦的是：**文件合并成功之后的“解析 -> 切片 -> 向量化 -> 索引”**。
- 也就是说，“上传”本身还是同步 HTTP 上传，只是“上传完成后的文档处理”被异步化了。

如果面试官抠字眼，你应该这样答：

> 项目里真正通过 Kafka 解耦的是“合并后的文档处理链路”，即解析、切片、向量化和索引。上传分片本身仍然走同步接口，这样前端可以实时拿到进度和断点续传状态。

### 2.2 入口代码

- 上传分片接口：`src/main/java/com/yizhaoqi/smartpai/controller/UploadController.java`
- 合并接口：`src/main/java/com/yizhaoqi/smartpai/controller/UploadController.java`
- Kafka 发送配置：`src/main/java/com/yizhaoqi/smartpai/config/KafkaConfig.java`
- Kafka 消费端：`src/main/java/com/yizhaoqi/smartpai/consumer/FileProcessingConsumer.java`

### 2.3 完整流程

#### 第一步：前端完成所有分片上传后，调用 merge 接口

后端 merge 入口在 `UploadController#mergeFile`。

它会先做这些事：

1. 查 `FileUpload` 记录，确认文件存在。
2. 校验当前用户是否有权操作这个文件。
3. 判断文件是不是已经合并过。
4. 判断文件是不是正在被其他请求合并。
5. 检查 Redis 记录的已上传分片数是否等于总分片数。
6. 将文件状态从 `UPLOADING` 原子更新为 `MERGING`。

这一段最关键的代码是：

```java
int updatedRows = fileUploadRepository.updateStatusIfCurrent(
        fileUpload.getId(),
        FileUpload.STATUS_UPLOADING,
        FileUpload.STATUS_MERGING
);
```

这段代码的意义不是“普通更新状态”，而是：

- 防止重复 merge
- 防止两个并发请求同时触发合并
- 防止状态被覆盖

也就是把 merge 过程做成了一个轻量的状态机。

#### 第二步：调用 UploadService 完成 MinIO 合并

`UploadController#mergeFile` 会调用：

```java
objectUrl = uploadService.mergeChunks(request.fileMd5(), request.fileName(), userId);
```

`UploadService#mergeChunks` 会：

1. 从数据库查出所有 `ChunkInfo`
2. 校验分片数量是否与预期一致
3. 去 MinIO 挨个校验每个分片对象是否存在
4. 用 MinIO 的 `composeObject` 合成 `merged/{fileMd5}`
5. 删除旧分片对象
6. 删除 Redis Bitmap
7. 更新 `FileUpload.status = COMPLETED`
8. 生成预签名 URL

这里有两个面试高频点：

##### 高频点 1：为什么不用本地文件合并？

因为本地下载所有分片再拼接，对 1GB 级文件会带来：

- 磁盘 I/O 压力
- 临时文件管理复杂
- 单实例资源占用高

项目这里直接利用 MinIO 的 `composeObject` 做对象级合并，更适合对象存储架构。

##### 高频点 2：为什么 merge 成功后就把状态设成 COMPLETED？

代码现状就是这样设计的：`FileUpload` 的上传状态描述的是“原始文件是否已合并可用”，而不是“是否已经完成知识库索引”。  
所以：

- `COMPLETED` = 文件上传和合并已完成
- 但不等于“解析和索引一定已经成功”

这点你必须知道，因为这是一个很容易被问到的状态语义问题。

#### 第三步：合并成功后，发送 Kafka 任务

merge 成功以后，`UploadController#mergeFile` 会构造 `FileProcessingTask`：

```java
FileProcessingTask task = new FileProcessingTask(
        request.fileMd5(),
        objectUrl,
        request.fileName(),
        fileUpload.getUserId(),
        fileUpload.getOrgTag(),
        fileUpload.isPublic()
);
```

这里传的字段很关键：

- `fileMd5`：唯一文件标识
- `filePath`：其实是 MinIO 的预签名 URL
- `fileName`
- `userId`
- `orgTag`
- `isPublic`

也就是说，**Kafka 消息里不仅有文件位置，还有权限信息**。  
这样消费者在做后续索引时，就能把权限元数据一并写进 ES。

真正发送 Kafka 的代码：

```java
kafkaTemplate.executeInTransaction(kt -> {
    kt.send(kafkaConfig.getFileProcessingTopic(), task);
    return true;
});
```

这里面试官会问：

##### 问：为什么要用 `executeInTransaction`？

你应该答：

- 这是 Kafka Producer 级别的事务
- 目的是提高消息发送可靠性
- 避免某些异常情况下出现“部分发送成功但应用认为失败”的问题

但要注意说严谨：

- 它**不是**和 MySQL 组成了分布式事务
- 它只是让 Kafka 发送这一段更可靠

#### 第四步：Kafka 消费端异步处理文档

消费端在 `FileProcessingConsumer#processTask`：

```java
fileStream = downloadFileFromStorage(task.getFilePath());
parseService.parseAndSave(task.getFileMd5(), fileStream, task.getUserId(), task.getOrgTag(), task.isPublic());
VectorizationService.VectorizationUsageResult vectorizationResult = vectorizationService.vectorizeWithUsage(...);
updateActualEmbeddingUsage(task, vectorizationResult);
```

它把“重处理”放在后台线程完成：

1. 下载合并后的文件
2. 解析文档
3. 文本切片
4. embedding
5. ES 批量索引
6. 回写实际 embedding token 和切片数

### 2.4 Kafka 配置你必须会讲

`KafkaConfig` 里最关键的是三部分：

#### 1. Topic 创建

- 主 Topic：`file-processing-topic1`
- 死信 Topic：`file-processing-dlt`

#### 2. Producer 可靠性

- `acks = all`
- `enable.idempotence = true`
- `retries = 3`
- `transactionIdPrefix = file-upload-tx-`

#### 3. 消费失败重试和死信

```java
DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
        kafkaTemplate,
        (record, ex) -> new TopicPartition(fileProcessingDltTopic, record.partition()));

DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, new FixedBackOff(3000L, 4));
```

面试时你可以这样总结：

> 这套链路通过 Kafka 将上传接口和文档处理后台任务解耦，前者保证上传可恢复和实时反馈，后者保证解析、向量化和索引不阻塞用户请求；同时通过 Kafka 的幂等生产、事务发送、固定退避重试和死信队列提升整体稳定性。

### 2.5 这条职责最容易被追问的点

#### 问：为什么不用同步处理？

答：

- 文档解析、embedding、ES 批量索引都是高耗时操作
- 如果放在上传请求里做，会导致接口超时、用户等待长、失败恢复差
- 异步化后，上传成功和知识入库成功被拆成两个阶段，更利于吞吐和稳定性

#### 问：如果 Kafka 消费失败会怎么样？

答：

- 会抛异常让 `DefaultErrorHandler` 接手
- 每 3 秒重试一次，最多 4 次
- 失败耗尽后进入 DLT

#### 问：上传成功但文档搜索不到可能是什么原因？

答：

常见可能性有：

1. merge 完成，但 Kafka 消费失败
2. 解析失败
3. embedding 接口失败
4. ES bulk index 失败
5. 消息进了死信队列

这也是为什么“上传完成”和“知识库入库完成”不是一回事。

---

## 三、职责 2：实现大文件分片上传与断点续传，使用 Redis Bitmap 记录分片状态，结合 MinIO 按文件 MD5 进行分片存储与合并，保证上传幂等性与文件一致性

### 3.1 这个职责的真实目标

它解决的是大文件上传的 4 个核心问题：

1. 浏览器和服务端单次请求不能太大
2. 网络中断后不能从头再传
3. 同一个文件重复上传不能造成脏数据
4. 最终合并出来的文件必须和原文件一致

### 3.2 前端怎么做切片和 MD5

前端在 `frontend/src/utils/common.ts` 里用 `SparkMD5` 计算整个文件的 MD5。  
注意这里是按 5MB 一块一块读，再累积 hash，不是一次性把整个文件读进内存。

对应逻辑：

- 分片大小：`5 * 1024 * 1024`
- 每次读一块 `blob`
- `spark.append(...)`
- 直到整个文件结束后 `spark.end()`

这样做的价值：

- 生成一个稳定的全文件标识 `fileMd5`
- 后续断点续传、对象命名、幂等控制都围绕这个 MD5 展开

### 3.3 后端如何表示“一个文件正在上传”

第一次收到某个 `fileMd5 + userId` 的上传时，会在 `FileUpload` 表里创建一条记录：

- `fileMd5`
- `fileName`
- `totalSize`
- `status = UPLOADING`
- `userId`
- `orgTag`
- `isPublic`

这个动作在 `UploadService#getOrCreateFileUpload`。

注意这里不是仅靠 Redis 保存状态，而是：

- **MySQL 保存文件级元数据**
- **Redis 保存短期进度**

这是个常见面试点：  
为什么两者都要有？

答：

- MySQL 适合长期元数据和幂等校验
- Redis 适合高频进度写入和位图查询

### 3.4 Redis Bitmap 到底是怎么用的

这个项目对每个文件维护一个 Redis key：

`upload:{userId}:{fileMd5}`

然后：

- 第 `chunkIndex` 片上传成功，就把该 bit 设为 1
- 未上传的 bit 保持 0

关键方法：

- `isChunkUploaded`
- `markChunkUploaded`
- `getUploadedChunks`
- `isBitSet`

#### 为什么 Bitmap 适合这个场景

因为分片上传状态本质上就是一个布尔数组：

- 第 0 片是否上传
- 第 1 片是否上传
- ...
- 第 N 片是否上传

Bitmap 的优点：

- 内存占用极低
- 单片查询 O(1)
- 全量进度扫描也很快

#### 为什么 `getUploadedChunks` 要一次性读整个位图

代码里不是循环 `GETBIT` 205 次，而是先把整段 bitmap 二进制取出来，再自己解析 bit 位：

```java
byte[] bitmapData = redisTemplate.execute((RedisCallback<byte[]>) connection -> {
    return connection.get(redisKey.getBytes());
});
```

然后遍历解析。

这样做的原因：

- 降低 Redis 往返次数
- 对大文件分片数多时更高效

### 3.5 MinIO 如何存分片和合并文件

分片对象路径：

- `chunks/{fileMd5}/{chunkIndex}`

合并后对象路径：

- `merged/{fileMd5}`

为什么用 `fileMd5` 而不是 `fileName`？

因为：

- 同名文件内容不同，不能覆盖
- 文件名可能重复
- MD5 更适合作为内容级标识

所以这里“按文件 MD5 存储”的真正含义是：

- 用文件内容哈希作为对象命名主键
- 保证对象定位稳定
- 让幂等控制围绕内容而不是名称

### 3.6 幂等性是怎么做到的

这个项目的幂等不是靠单一手段，而是 3 层一起做的：

#### 第一层：FileUpload 幂等

`getOrCreateFileUpload` 先查 `fileMd5 + userId` 是否已有记录。  
如果并发插入导致唯一约束冲突，会捕获 `DataIntegrityViolationException` 再查一次已有记录。

#### 第二层：Redis Bitmap 幂等

如果 Redis 已经标记某个分片上传成功，说明这个分片理论上不该重复上传。

#### 第三层：ChunkInfo 幂等

即使 Redis 和 MinIO 状态出现短暂不一致，数据库里的 `ChunkInfo` 也能作为分片级元数据兜底。  
保存 `ChunkInfo` 时如果重复插入，代码会捕获 `DataIntegrityViolationException`，按幂等成功处理。

### 3.7 为什么说它支持断点续传

断点续传本质上依赖 3 件事：

1. 前端重新选择文件后，再次计算 MD5
2. 后端根据 MD5 返回已上传分片列表
3. 前端只补传缺失分片

前端“续传”逻辑在知识库页面：

- 如果本地还保留 `row.file`，直接继续传
- 如果没有，就要求用户重新选同一个文件
- 重新计算 MD5
- 不一致直接报错
- 一致才去调 `/upload/status`

这个设计很合理，因为：

- 前端没有保留原始 `File` 对象时，浏览器无法凭空继续读
- 必须由用户重新提供同一个本地文件
- 用 MD5 可以保证“这真的是同一份文件”

### 3.8 你最容易被问到的异常场景

#### 场景 1：Redis 说这个分片已经上传了，但数据库里没有记录

代码处理方式：

1. 先计算当前分片 MD5 和应有路径
2. 去 MinIO 查这个对象在不在
3. 如果对象在，就补数据库记录
4. 如果对象不在，就把它当作没传过，重新上传

这是一个非常典型的“状态补偿”设计，面试时很加分。

#### 场景 2：MinIO 上传成功了，但 Redis setBit 失败

代码里这里不会抛出异常中断整个流程，而是记日志继续走。

这是一个权衡：

- 好处：已经成功写入的分片不会因为 Redis 短暂异常而视为失败
- 风险：后面需要靠 MinIO/数据库状态做补偿

#### 场景 3：merge 时发现分片数量不一致

会直接报错，不允许合并。  
因为如果数据库记录数和理论总分片数不一致，说明文件不完整。

#### 场景 4：merge 时某个分片对象在 MinIO 不存在

也会直接报错，不允许合并。  
这能保证最终文件一致性。

### 3.9 这一条职责你该怎么收口

面试时建议这样总结：

> 我们把大文件上传拆成“内容标识、分片状态、对象存储、元数据记录、合并校验”五个层次。前端通过 MD5 标识文件身份，后端通过 Redis Bitmap 记录分片进度，通过 MinIO 存储分片和合并文件，通过 MySQL 保存文件与分片元数据，并在 merge 前做数量和对象存在性校验，从而实现断点续传、上传幂等和最终文件一致性。

---

## 四、职责 3：设计 RAG 检索链路，将用户问题与检索片段拼接生成增强型 prompt，结合上下文、语义召回优化检索效果

### 4.1 先把 RAG 这条链分成两段讲

RAG 不只是“检索 + LLM”，而是两条链：

#### 文档入库链

`上传完成 -> ParseService -> 切片 -> DocumentVector -> embedding -> EsDocument -> Elasticsearch`

#### 查询问答链

`用户提问 -> query embedding -> 混合检索 -> 构造 context -> system prompt -> LLM 生成 -> 流式返回`

面试官通常最怕候选人把“入库”和“查询”混在一起讲。你一定要分开。

### 4.2 文档是怎么切片进入 RAG 知识库的

文档解析入口在 `ParseService#parseAndSave`。

逻辑分两类：

- PDF：页级解析 + 去页眉页脚 + 按页切片
- 非 PDF：Tika `AutoDetectParser` 流式解析

真正的切片策略是“父块 - 子块”：

1. 大文本先累计到父块大小
2. 父块再切成更小的语义子块
3. 每个子块入 `DocumentVector`

这里的关键点是：

- 不是整篇文档直接 embedding
- 是先切片，再 embedding
- 检索粒度是 chunk，而不是整篇文档

### 4.3 为什么要保留 pageNumber 和 anchorText

`DocumentVector` 和 `EsDocument` 里都保留了：

- `pageNumber`
- `anchorText`

原因是：

1. 便于前端做 PDF 单页预览
2. 便于模型回答时引用来源页码
3. 便于回答后做“从答案跳回原文”

这说明这个项目的 RAG 不是只关注“答出来”，而是关注“答案可追溯”。

### 4.4 查询时 RAG 真正从哪开始

聊天主链路在 `ChatHandler#processMessage`。

流程顺序非常重要：

1. 限流
2. 获取或创建 conversationId
3. 读取 Redis 会话历史
4. 调混合检索 `searchWithPermission`
5. 把检索结果拼成 context
6. 调 LLM provider
7. 流式返回
8. 最后把本轮对话历史写回 Redis

面试官会追问：

#### 问：多轮对话里的检索会考虑历史消息吗？

当前代码里：

- **检索 query 只用当前 `userMessage`**
- 历史消息会加入模型输入，但不参与 query rewrite

也就是说：

- 生成层支持多轮
- 检索层没有做显式 query rewrite

你一定要说准确，不要说成“多轮检索增强”。

### 4.5 RAG 的 prompt 是怎么构造的

`ChatHandler#buildContext` 会把搜索结果组装成：

```text
[1] (文件名 | 第X页) 片段文本
[2] (文件名) 片段文本
```

然后 `LlmProviderRouter#buildMessages` 再把这段 context 放到 system message 中：

```text
规则说明

<<REF>>
[1] ...
[2] ...
<<END>>
```

最后再加：

- 历史消息
- 当前用户提问

这个设计背后的思路是：

- system prompt 放规则和参考内容，优先级最高
- 参考内容加边界标记，减少模型误把它当普通聊天内容
- 用 `[1] [2]` 编号方便后续回答引用

### 4.6 为什么说这是增强型 prompt

因为模型最终拿到的输入不是单纯的：

`用户问题`

而是：

`规则 + 检索片段 + 对话历史 + 当前问题`

这正是 RAG 里的 prompt augmentation。

### 4.7 这条职责最常见追问

#### 问：为什么不把整篇文档都塞给模型？

答：

- token 成本高
- 噪声太多
- 大量无关文本会干扰答案
- 当前项目只取 topK=5，并且每条 snippet 截断到 300 字，控制上下文长度

#### 问：你们做了 query rewrite 吗？

答：

- 当前代码没有显式 query rewrite
- 是“当前问题直接检索 + 历史消息参与生成”

#### 问：你们怎么做引用回溯？

答：

- `buildContext` 时同时构造 `referenceNumber -> ReferenceInfo` 映射
- 回答结束后一起保存到会话历史里
- 后续前端可以基于编号查文件、页码、chunk、证据片段

---

## 五、职责 4：基于 Elasticsearch 构建“关键词+语义”双路检索机制，结合 KNN 召回与 BM25 重排序提升检索相关性

### 5.1 先把这句话讲严谨

你现在简历写法基本是对的。  
但要注意：

- 当前实现不是 RRF
- 当前实现也不是单独 reranker 模型
- 而是：**KNN 候选召回 + 文本关键词约束 + BM25 rescore**

### 5.2 ES 索引 mapping 决定了它怎么检索

`knowledge_base` 索引 mapping：

- `textContent`：`text`，使用 `ik_max_word` / `ik_smart`
- `vector`：`dense_vector`，`dims=2048`，`similarity=cosine`
- `userId / orgTag / isPublic`：权限过滤字段

这意味着它支持：

1. 中文关键词检索
2. 语义向量检索
3. 同索引内做权限过滤

### 5.3 searchWithPermission 的核心思想

`HybridSearchService#searchWithPermission` 是全项目最值得你背的检索方法。

它的流程：

#### 1. 获取用户有效组织标签

通过 `OrgTagCacheService#getUserEffectiveOrgTags` 获取：

- 用户直接拥有的标签
- 所有父级标签
- 默认标签 `DEFAULT`

这一步的目的不是辅助显示，而是**后面作为检索权限过滤条件**。

#### 2. 获取用户数据库 ID

因为 ES 里存的是 `userId` 字段，检索时要过滤“属于我上传的文档”。

#### 3. 生成 query vector

调用 embedding 模型，把用户问题转成向量。  
如果失败，直接降级为纯文本检索。

#### 4. KNN 召回

在 `vector` 字段上做 KNN：

- `k = topK * 30`
- `numCandidates = topK * 30`

也就是说，最终只要 topK，但先从向量空间里召回更大的候选窗口。

#### 5. 文本 match + 权限过滤

搜索 query 的 bool 条件里：

- `must match(textContent, query)`
- `filter` 里只允许：
  - 本人文档
  - 公开文档
  - 所属组织文档

#### 6. BM25 rescore

在候选窗口上再做一次 BM25 重排：

- `queryWeight = 0.2`
- `rescoreQueryWeight = 1.0`

意思是：

- 保留一部分向量相似度分数
- 但排序主导权更多交给 BM25

### 5.4 为什么这样做比单路检索更好

#### 单纯关键词检索的问题

- 同义词问题
- 语义改写问题
- 用户问法不和文档原文一致时容易漏召回

#### 单纯向量检索的问题

- 语义相近但关键词不准确时会误召回
- 企业知识库场景里经常需要“术语必须命中”

#### 混合检索的好处

- KNN 负责语义覆盖面
- 关键词 match 负责基本精准性
- BM25 rescore 负责进一步优化排序

### 5.5 为什么不是直接“关键词检索 + 向量检索两次再手工融合”

因为当前项目使用的是 Elasticsearch 原生能力：

- 同一个索引
- 同一个请求里 KNN + query + rescore

好处是：

- 实现简单
- 工程复杂度低
- 不需要额外维护多套召回结果融合逻辑

### 5.6 权限过滤为什么放在检索层，而不是回答后过滤

这是面试高频核心问题。

正确做法必须是：

- 检索时就把不该看的 chunk 排除掉
- 不让 LLM 接触无权限内容

如果等回答后再过滤，风险是：

- 模型已经看过敏感信息
- 即便最后不展示，也可能在回答中泄漏

所以当前项目把：

- `userId`
- `orgTag`
- `isPublic`

直接放进 ES 文档，用检索条件过滤，这是合理且专业的设计。

### 5.7 你必须知道的降级策略

如果 query embedding 失败：

- 不报错终止
- 自动走 `textOnlySearchWithPermission`

也就是说系统的检索可用性设计是：

- 优先混合检索
- 失败则退化到纯文本

这个点很加分，因为它体现了线上稳定性思维。

### 5.8 这一条职责你该怎么收口

> 我们把 ES 当成统一检索底座，用 `textContent` 字段做中文关键词匹配，用 `dense_vector` 做语义向量召回，再通过 `BM25 rescore` 对 KNN 候选集重排序。同时把 `userId`、`orgTag`、`isPublic` 一起入索引，在检索层完成权限裁剪，保证召回相关性和数据隔离同时成立。

---

## 六、职责 5：基于 WebSocket 实现前后端长连接通信与回答流式返回，支持多轮对话、历史消息查看和实时交互反馈

### 6.1 这里的流式返回到底是什么

这部分一定要说准确：

- 前后端之间：**WebSocket**
- 上游模型接口：也是流式返回，但代码里通过 WebClient 订阅流
- 最终对前端可见的协议：**WebSocket chunk 推送**

所以不要说成：

- “我们前端是 SSE”

当前代码主链并不是 SSE。

### 6.2 WebSocket 如何建立连接

`WebSocketConfig` 注册：

- 路径：`/chat/{token}`

也就是说，前端建立连接时会把 JWT token 放在路径里。

`ChatWebSocketHandler#afterConnectionEstablished` 会：

1. 从 URI 提取 token
2. 校验 JWT 是否有效
3. 解析 userId
4. 建立 `userId -> WebSocketSession` 映射
5. 向前端回发 `sessionId`

这段的价值：

- 让后端知道当前是谁在聊天
- 后续引用映射和停止响应都依赖 `sessionId`

### 6.3 聊天消息是怎么进入 RAG 链路的

`ChatWebSocketHandler#handleTextMessage` 收到普通文本消息后，直接调用：

```java
chatHandler.processMessage(userId, payload, session);
```

在这个方法里，消息会进入：

1. 限流
2. 获取/创建会话
3. 读取历史
4. 检索
5. 构造 context
6. 调 LLM
7. 分块回传

### 6.4 “多轮对话”在代码里是怎么实现的

多轮的关键不在数据库，而在 Redis：

- `user:{userId}:current_conversation`
- `conversation:{conversationId}`

当前主链路会话历史的存储介质是 **Redis**，TTL 7 天。

这点要注意，因为你简历里如果直接说“会话历史 MySQL 落库”，会被代码打脸。

更严谨的说法是：

> 当前聊天主链路的实时会话历史保存在 Redis，仓库中也存在 MySQL 的 Conversation 实体和服务，用于对话记录模型扩展；但 WebSocket 主链里的历史读取与写回，当前主要走 Redis。

### 6.5 模型回答为什么能一个字一个字返回

`LlmProviderRouter#streamResponse` 调用模型接口时：

- `stream = true`
- `bodyToFlux(String.class)`
- 每个 chunk 到来时触发 `processChunk`

`processChunk` 会从流里提取：

- `usage`
- `delta.content`

然后把 `content` 逐块传给 `onChunk`

`ChatHandler` 里的 `onChunk` 实现会：

1. 把内容追加到 `responseBuilder`
2. 调 `sendResponseChunk(session, chunk)` 发给前端

发给前端的数据格式不是裸文本，而是：

```json
{ "chunk": "..." }
```

### 6.6 回答完成怎么判断

这个项目没有单独做一个“模型完成回调事件总线”，而是用了一个相对实用的策略：

- 启动后台监控线程
- 如果一段时间内响应内容长度不再增长，就视为回答完成
- 然后：
  - 发送 completion 通知
  - 更新会话历史
  - 清理会话状态

这不是最优雅的实现，但它是实际可用的工程方案。  
面试时如果被问“有没有更好的方式”，你可以说：

- 更好的方式是直接依赖上游流结束事件做更精确的完成判定
- 当前实现是一个兼顾兼容性和落地速度的方案

### 6.7 停止回答是怎么做的

代码里维护了 `stopFlags`：

- 某个 session 收到 stop 指令
- 对应 sessionId 置 `true`
- `sendResponseChunk` 发送前先看 stop flag
- 如果标志为 true，就跳过后续 chunk 发送

这说明“停止回答”不是中断上游 HTTP 请求，而是先从输出侧截断。

### 6.8 这一条职责面试时怎么说最稳

> 前后端之间通过 WebSocket 建立长连接，后端在连接建立时完成 JWT 校验并绑定用户会话。每次消息进入后，会先执行检索和 prompt 组装，再调用流式模型接口；模型返回的增量内容被逐 chunk 转发给前端，从而实现打字机式回答体验。同时，系统基于 Redis 维护会话 ID、最近对话历史和引用映射，支持多轮上下文延续、历史查看和回答来源追踪。

---

## 七、职责 6：设计 MySQL 存储方案，落库用户信息、会话记录、文档元数据与向量化相关信息，支撑会话追踪与知识引用

### 7.1 这一条必须说得最严谨

这条职责里“用户信息、文档元数据、向量化相关信息”是完全成立的。  
但“会话记录”在当前代码里要分开讲：

- **实时聊天主链路的历史记录当前主要存在 Redis**
- 仓库中**确实有** MySQL 的 `Conversation` 实体和 `ConversationService`
- 但 `ChatHandler` 当前没有直接调用 `ConversationService.recordConversation`

所以更稳的讲法是：

> 设计了用户、文件、分片、切片、对话相关的数据模型；其中用户信息、文件元数据、切片文本和权限字段落在 MySQL，实时会话历史主链当前保存在 Redis，同时保留了 MySQL Conversation 模型用于对话记录扩展与查询能力。

### 7.2 MySQL 在项目里的核心实体

#### 1. User

承载：

- 用户名
- 密码
- 角色
- 主组织
- 所属组织标签

#### 2. FileUpload

承载文件级元数据：

- fileMd5
- fileName
- totalSize
- status
- userId
- orgTag
- isPublic
- 预估/实际 embedding token
- 预估/实际 chunk 数

这是文档生命周期的主表。

#### 3. ChunkInfo

承载分片级信息：

- fileMd5
- chunkIndex
- chunkMd5
- storagePath

这是上传链路的重要中间表。

#### 4. DocumentVector

承载切片级文本和检索元数据：

- fileMd5
- chunkId
- textContent
- pageNumber
- anchorText
- userId
- orgTag
- isPublic

它在当前项目里更像是：

- 向量化前的 chunk 文本表
- 重建 ES 索引的数据来源

虽然类名叫 `DocumentVector`，但你不能误说“这里已经把向量存在 MySQL 里了”。  
当前代码里它存的是切片文本和相关元数据，而不是实际 float 向量数组。

#### 5. Conversation

仓库里存在 `Conversation` 实体：

- `question`
- `answer`
- `timestamp`
- `user`

但当前 WebSocket 主链的实时对话并没有直接写这张表。

### 7.3 为什么说这些表支撑了知识引用

知识引用依赖的不只是聊天记录，还依赖：

- `fileMd5`
- `chunkId`
- `pageNumber`
- `anchorText`
- `fileName`

这些数据来源横跨：

- MySQL：`FileUpload`、`DocumentVector`
- Elasticsearch：`EsDocument`
- Redis：当前 session 的引用映射

所以你可以说：

> 我设计的不是单张“会话表”，而是围绕“文件、切片、引用、权限、会话状态”这几个维度去组织存储结构，让文档可以从上传追踪到切片、从切片追踪到检索结果、再从检索结果追踪到回答引用。

### 7.4 面试官最容易追问你的地方

#### 问：为什么实时会话历史不直接全放 MySQL？

答：

- 聊天场景写频高、读取最近上下文频繁
- Redis 更适合按会话 ID 快速读写最近消息
- TTL 管理也方便

#### 问：那 MySQL 的 Conversation 表有什么意义？

答：

- 为长期持久化和后台查询保留模型基础
- 适合后续做用户会话统计、审计、后台管理
- 当前主链先用 Redis 提升实时性能，MySQL Conversation 是扩展点

#### 问：为什么切片文本还要在 MySQL 再存一份？

答：

- ES 是检索索引，不是唯一事实来源
- MySQL 保留 chunk 原文，便于：
  - 重建索引
  - 校验数据
  - 回溯引用
  - 重新 embedding

---

## 八、你面试时一定要主动说清楚的“代码事实”

这一节非常重要，决定你会不会被问穿。

### 8.1 必须说清楚的事实 1

Kafka 解耦的是：

- merge 成功后的解析、切片、向量化、索引

不是：

- 每个分片上传都进 Kafka

### 8.2 必须说清楚的事实 2

混合检索当前实现是：

- KNN 候选召回
- `match(textContent)` 关键词约束
- BM25 rescore

不是：

- RRF
- 独立 reranker 服务
- 查询改写 + 多阶段代理

### 8.3 必须说清楚的事实 3

前后端回答流式返回当前主要是：

- WebSocket

不要讲成 SSE 主链。

### 8.4 必须说清楚的事实 4

实时会话历史主链当前在 Redis。  
MySQL 中虽然有 `Conversation` 模型，但当前 WebSocket 主链没有直接调用它持久化每轮对话。

### 8.5 必须说清楚的事实 5

`DocumentVector` 这张表当前主要保存的是：

- 切片文本
- 页码
- 锚点
- 权限元数据

不是完整的向量数组存储表。

---

## 九、建议你重点背下来的代码

如果你时间有限，优先吃透下面这些文件和方法：

### 上传与异步链路

- `UploadController#uploadChunk`
- `UploadController#mergeFile`
- `UploadService#uploadChunk`
- `UploadService#mergeChunks`
- `KafkaConfig#kafkaListenerContainerFactory`
- `FileProcessingConsumer#processTask`

### RAG 入库与检索

- `ParseService#parseAndSave`
- `ParseService#splitTextIntoChunksWithSemantics`
- `VectorizationService#vectorizeWithUsage`
- `HybridSearchService#searchWithPermission`
- `ChatHandler#processMessage`
- `ChatHandler#buildContext`
- `LlmProviderRouter#buildMessages`

### 存储与权限

- `DocumentVector`
- `FileUpload`
- `ChunkInfo`
- `Conversation`
- `OrgTagCacheService#getUserEffectiveOrgTags`

---

## 十、最后给你的简历口述版收口

如果面试官让你整体介绍这个项目，可以这样说：

> 我在这个项目里主要负责两条核心链路：一条是文档上传入库链路，一条是基于 RAG 的问答链路。上传侧我做了大文件分片上传、Redis Bitmap 进度记录、MinIO 分片存储与对象合并，并通过 Kafka 将上传完成后的解析、切片、向量化和 Elasticsearch 索引异步化，提升入库稳定性和吞吐。问答侧我设计了基于 Elasticsearch 的关键词加语义混合检索，使用 KNN 做向量召回、BM25 做重排序，并在检索层完成用户权限过滤，再把召回片段拼成增强型 prompt，通过 WebSocket 向前端流式返回结果，同时维护会话历史和引用映射，保证回答相关性、实时交互体验和来源可追溯。  

---

## 十一、如果你要继续往下准备，建议这样练

### 第一轮

把下面 6 个问题练到能脱稿讲：

1. 上传一个 1GB 文件时，系统完整流程是什么？
2. Redis Bitmap 为什么适合做断点续传？
3. Kafka 在你们项目里到底解耦了什么？
4. 你们的混合检索为什么不是纯向量检索？
5. 权限过滤为什么要放在检索层？
6. 实时会话历史为什么先放 Redis 而不是 MySQL？

### 第二轮

对着代码逐段练习：

1. `UploadService#uploadChunk`
2. `UploadService#mergeChunks`
3. `HybridSearchService#searchWithPermission`
4. `ChatHandler#buildContext`
5. `LlmProviderRouter#buildMessages`

你只要能把这 5 段讲顺，面试里的大多数追问都能接得住。
