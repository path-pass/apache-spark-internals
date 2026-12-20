# DeserializationStream

*DeserializationStream* 是用于读取序列化对象的流的抽象。

## readObject 方法 { #readObject }

```scala
readObject[T: ClassTag](): T
```

readObject……FIXME

以下情况会使用 readObject……FIXME

## readKey 方法 { #readKey }

```scala
readKey[T: ClassTag](): T
```

readKey [读取](#readObject)表示键值记录中键的对象。

以下情况会使用 readKey……FIXME

## readValue 方法 { #readValue }

```scala
readValue[T: ClassTag](): T
```

readValue [读取](#readObject)表示键值记录中值的对象。

以下情况会使用 readValue……FIXME

## asIterator 方法 { #asIterator }

```scala
asIterator: Iterator[Any]
```

asIterator……FIXME

以下情况会使用 asIterator……FIXME

## asKeyValueIterator 方法 { #asKeyValueIterator }

```scala
asKeyValueIterator: Iterator[Any]
```

asKeyValueIterator……FIXME

以下情况会使用 asKeyValueIterator……FIXME
