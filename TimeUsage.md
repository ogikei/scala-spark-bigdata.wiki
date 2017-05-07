## ::

```scala
def dfSchema(columnNames: List[String]): StructType =
  StructType(
    StructField(columnNames.head, StringType, nullable = false) ::
      columnNames.tail.map(name => StructField(name, DoubleType, nullable = false))
  )
```

```scala
List(StructField(StringType), StructField(DoubleType)...)
```

## _*

```scala
def row(line: List[String]): Row =
  Row(line.head.toString :: line.tail.map(_.toDouble): _*)
```

Seqを可変長引数に渡すときに指定する。

## zipWithIndex

```scala
val categoryMappings = List(
  List("t01", "t03", "t11", "t1801", "t1803"),
  List("t05", "t1805"),
  List("t02", "t04", "t06", "t07", "t08", "t09", "t10", "t12", "t13", "t14", "t15", "t16", "t18")
).zipWithIndex
```

```scala
List[(List[String], Int)] = List((List(t01, t03, t11, t1801, t1803),0), (List(t05, t1805),1), (List(t02, t04, t06, t07, t08, t09, t10, t12, t13, t14, t15, t16, t18),2))
```

## flatMap

```scala
val groups: Map[Int, List[Column]] = columnNames
  .foldLeft(List.empty[(Int, Column)])((acc, name) => {
    categoryMappings
      // Some(index, new Column(name)), Some(index, new Column(name)), ...
      // にしないとflatMapでエラーが出る
      // Optionという箱で包んでいて、flattenによりその箱が無くなるというイメージ
      // なので、List[(Int, Column)]が返ってくる
      .flatMap {
        case (prefixes, index) if prefixes.exists(name.startsWith) => Some(index, new Column(name))
        case _ => None
      }
      .sortBy(_._1)
      // Some(index, new Column(name))
      .headOption match {
        case Some(tuple) => tuple :: acc
        case None => acc
      }
  })
  .groupBy(_._1)
  .mapValues(_.map(_._2))
```

ここでは、categoryMappingsに当てはまるカラム（columnNames）を抜き出している。

```scala
Map[Int,List[org.apache.spark.sql.Column]] = Map(2 -> List(t141555, t100110), 0 -> List(t118010011, t033400, t010101))
```

## flatMapの注意点

### flattenの型不一致

```scala
Seq(Seq(1,2,3), Seq(), Seq(5,6)) flatMap { x => x.size }
```

このような場合エラーとなる。

```scala
found   : Int
required: scala.collection.GenTraversableOnce[?]
          Seq(Seq(1,2,3), Seq(), Seq(5,6)) flatMap { x => x.size }
```

何故なら、Seq(3, 0, 2)はflattenできないからである。

### Listにタプルを格納する場合の型の注意点

```scala
scala> List((1,2), None, (5,6))
res25: List[Product with Serializable] = List((1,2), None, (5,6))
```

Noneを要素に混ぜるとProduct with Serializableという型になってしまう。

```scala
scala> List(Some(1,2), None, Some(5,6))
res27: List[Option[(Int, Int)]] = List(Some((1,2)), None, Some((5,6)))
```

Someで包んであげることで、型をOption[(Int, Int)]とすることができる。

```scala
scala> List(Some(1,2), None, Some(5,6)) flatten
res28: List[(Int, Int)] = List((1,2), (5,6))
```

更にこれをflattenしてあげると、Noneが削除されてきれいに要素を取り出すことができる。