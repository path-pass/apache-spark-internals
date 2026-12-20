# KVStore { #kvstore }

`KVStore` 是[键值存储](#implementations)的[抽象](#contract)。

`KVStore` 是 Java [Closeable]({{ java.api }}/java/io/Closeable.html) 接口的子类型。

## 契约 { #contract }

### <span id="count"> count { #count }

```java
long count(
  Class<?> type)
long count(
  Class<?> type,
  String index,
  Object indexedValue)
```

### <span id="delete"> delete { #delete }

```java
void delete(
  Class<?> type,
  Object naturalKey)
```

### <span id="getMetadata"> getMetadata { #getmetadata }

```java
<T> T getMetadata(
  Class<T> klass)
```

### <span id="read"> read { #read }

```java
<T> T read(
  Class<T> klass,
  Object naturalKey)
```

### <span id="removeAllByIndexValues"> removeAllByIndexValues { #removeallbyindexvalues }

```java
<T> boolean removeAllByIndexValues(
  Class<T> klass,
  String index,
  Collection<?> indexValues)
```

### <span id="setMetadata"> setMetadata { #setmetadata }

```java
void setMetadata(
  Object value)
```

### <span id="view"> view { #view }

```java
<T> KVStoreView<T> view(
  Class<T> type)
```

用于查看指定 `type` 的实体的 `KVStoreView`

### <span id="write"> write { #write }

```java
void write(
  Object value)
```

## 实现 { #implementations }

* [ElementTrackingStore](../status/ElementTrackingStore.md)
* [InMemoryStore](InMemoryStore.md)
* [LevelDB](LevelDB.md)
