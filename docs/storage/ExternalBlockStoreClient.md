# ExternalBlockStoreClient { #externalblockstoreclient }

`ExternalBlockStoreClient` 是一种 [BlockStoreClient](BlockStoreClient.md)，启用配置属性 [spark.shuffle.service.enabled](../external-shuffle-service/configuration-properties.md#spark.shuffle.service.enabled) 时，driver 和 executor 会使用它。

## 创建实例 { #creating-instance }

创建 `ExternalBlockStoreClient` 需要以下参数：

* <span id="conf"> [TransportConf](../network/TransportConf.md)
* <span id="secretKeyHolder"> `SecretKeyHolder`
* <span id="authEnabled"> `authEnabled` 标志
* <span id="registrationTimeoutMs"> `registrationTimeoutMs`

以下情况会创建 `ExternalBlockStoreClient`：

* 在启用配置属性 [spark.shuffle.service.enabled](../external-shuffle-service/configuration-properties.md#spark.shuffle.service.enabled) 的情况下，请求 `SparkEnv` 工具为 driver 和 executor [创建 SparkEnv](../SparkEnv.md#create) 时
