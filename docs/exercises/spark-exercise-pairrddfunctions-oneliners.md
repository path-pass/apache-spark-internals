== 练习：用 PairRDDFunctions 写单行代码

这组单行代码可以帮助你初步掌握 rdd:PairRDDFunctions.md[PairRDDFunctions] 的用法。

=== 练习

如果需求是把键相同的元素两两配对，并用配对后的值创建一个新的 RDD，你会怎么做？

[source, scala]
----
val users = Seq((1, "user1"), (1, "user2"), (2, "user1"), (2, "user3"), (3,"user2"), (3,"user4"), (3,"user1"))

// Input RDD
val us = sc.parallelize(users)

// ...your code here

// Desired output
Seq("user1","user2"),("user1","user3"),("user1","user4"),("user2","user4"))
----
