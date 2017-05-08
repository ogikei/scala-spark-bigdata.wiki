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

`Seq`を可変長引数に渡すときに指定する。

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

ここでは、`categoryMappings`に当てはまるカラム（`columnNames`）を抜き出している。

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

何故なら、`Seq(3, 0, 2)`は`flattenできない`からである。

### Listにタプルを格納する場合の型の注意点

```scala
scala> List((1,2), None, (5,6))
res25: List[Product with Serializable] = List((1,2), None, (5,6))
```

`None`を要素に混ぜると`Product with Serializable`という型になってしまう。

```scala
scala> List(Some(1,2), None, Some(5,6))
res27: List[Option[(Int, Int)]] = List(Some((1,2)), None, Some((5,6)))
```

`Some`で包んであげることで、型を`Option[(Int, Int)]`とすることができる。

```scala
scala> List(Some(1,2), None, Some(5,6)) flatten
res28: List[(Int, Int)] = List((1,2), (5,6))
```

更にこれを`flatten`してあげると、`Noneが削除されて`きれいに要素を取り出すことができる。

## when

```scala
val workingStatusProjection: Column =
  when('telfs >= 1.0 && 'telfs < 3.0, "working")
    .otherwise("not working")
    .as("working")
```

`when`にある条件と、それを満たした際の値を指定している。
また、`as`で新たにカラム名を定義している。

```scala
val ageProjection: Column =
  when('teage.between(15.0, 22.0), "young")
    .when('teage.between(23.0, 55.0), "active")
    .otherwise("elder")
    .as("age")
```

`between`で範囲を指定することも可能。

```scala
df
  .select(workingStatusProjection, sexProjection, ageProjection, primaryNeedsProjection, workProjection, otherProjection)
  .where('telfs <= 4.0) // Discard people who are not in labor force
```

データフレームの`select`に対し、定義した`Column`を渡してやることで扱うことができる。

## round

```scala
def timeUsageGrouped(summed: DataFrame): DataFrame = {
  summed
    .groupBy('working, 'sex, 'age)
    .agg(
      round(avg('primaryNeeds), 1).as("primaryNeeds"),
      round(avg('work), 1).as("work"),
      round(avg('other), 1).as("other")
    )
    .orderBy('working, 'sex, 'age)
}
```

1を指定した場合、小数点1桁までを四捨五入する。

```scala
def timeUsageGroupedTyped(summed: Dataset[TimeUsageRow]): Dataset[TimeUsageRow] = {
  import org.apache.spark.sql.expressions.scalalang.typed.avg

  def round1(d: Double) = (d * 10).round / 10d

  summed
    .groupByKey(row => (row.working, row.sex, row.age))
    .agg(
      avg(_.primaryNeeds),
      avg(_.work),
      avg(_.other)
    )
    .map {
      case ((working, sex, age), primaryNeeds, work, other) =>
        TimeUsageRow(working, sex, age, round1(primaryNeeds), round1(work), round1(other))
    }
    .orderBy('working, 'sex, 'age)
}
```

同じ`row.working`, `row.sex`, `row.age`でグループ化する。
`(working, sex, age), primaryNeeds, work, other`のようになる。