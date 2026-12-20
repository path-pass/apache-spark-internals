= DeserializationStream

*DeserializationStream* 是用于读取序列化对象的流的抽象。

== [[readObject]] readObject 方法

[source, scala]
----
readObject[T: ClassTag](): T
----

readObject……FIXME

以下情况会使用 readObject……FIXME

== [[readKey]] readKey 方法

[source, scala]
----
readKey[T: ClassTag](): T
----

readKey <<readObject, 读取>>表示键值记录中键的对象。

以下情况会使用 readKey……FIXME

== [[readValue]] readValue 方法

[source, scala]
----
readValue[T: ClassTag](): T
----

readValue <<readObject, 读取>>表示键值记录中值的对象。

以下情况会使用 readValue……FIXME

== [[asIterator]] asIterator 方法

[source, scala]
----
asIterator: Iterator[Any]
----

asIterator……FIXME

以下情况会使用 asIterator……FIXME

== [[asKeyValueIterator]] asKeyValueIterator 方法

[source, scala]
----
asKeyValueIterator: Iterator[Any]
----

asKeyValueIterator……FIXME

以下情况会使用 asKeyValueIterator……FIXME
