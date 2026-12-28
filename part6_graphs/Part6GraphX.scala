package ma.urgencenet.graphx

import org.apache.spark.graphx.{Edge, Graph, VertexId}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{SparkSession, functions => F}

/**
 * Partie 6.4 — Analyse de graphes avec Apache Spark GraphX (API Scala / RDD).
 * Charge les sommets et arêtes pondérées des transferts entre établissements,
 * puis calcule pour chaque groupe hospitalier (GHT-Atlantique, GHT-Nord, GHT-Sud) :
 *   - degrees (inDegrees, outDegrees, degrees)
 *   - connectedComponents
 *   - pageRank (tolérance = 0.0001)
 * Exporte les résultats en Parquet sous lake/gold/graph_analysis/graphx_metrics/.
 */
object Part6GraphX {
  case class FacilityAttr(facilityId: String, name: String, fType: String, city: String, ght: String)

  def parseFacilityLongId(fid: String): VertexId =
    fid.stripPrefix("F-").toLong

  def main(args: Array[String]): Unit = {
    val goldRoot = if (args.nonEmpty) args(0) else "s3a://lake/gold/graph_analysis"
    val spark = SparkSession.builder()
      .appName("UrgenceNet-Part6-GraphX-Scala")
      .getOrCreate()
    import spark.implicits._

    val vDf = spark.read.parquet(s"$goldRoot/graphx_vertices")
    val eDf = spark.read.parquet(s"$goldRoot/graphx_edges")

    val groups = vDf.select("hospital_group").distinct().as[String].collect()

    val allMetrics = groups.flatMap { ght =>
      val subV: RDD[(VertexId, FacilityAttr)] = vDf
        .filter($"hospital_group" === ght)
        .select("id", "name", "type", "city", "hospital_group")
        .rdd
        .map { r =>
          val idStr = r.getString(0)
          (parseFacilityLongId(idStr), FacilityAttr(idStr, r.getString(1), r.getString(2), r.getString(3), r.getString(4)))
        }

      val validIds = subV.map(_._1).collect().toSet
      val validIdsBc = spark.sparkContext.broadcast(validIds)

      val subE: RDD[Edge[Long]] = eDf
        .filter($"hospital_group" === ght)
        .select("src", "dst", "weight")
        .rdd
        .flatMap { r =>
          val s = parseFacilityLongId(r.getString(0))
          val d = parseFacilityLongId(r.getString(1))
          if (validIdsBc.value.contains(s) && validIdsBc.value.contains(d))
            Some(Edge(s, d, r.getLong(2)))
          else None
        }

      val graph = Graph(subV, subE)
      val inDeg = graph.inDegrees.collectAsMap()
      val outDeg = graph.outDegrees.collectAsMap()
      val totDeg = graph.degrees.collectAsMap()
      val cc = graph.connectedComponents().vertices.collectAsMap()
      val pr = graph.pageRank(0.0001).vertices.collectAsMap()

      subV.collect().map { case (vid, attr) =>
        (
          attr.facilityId,
          attr.name,
          attr.fType,
          attr.city,
          attr.ght,
          inDeg.getOrElse(vid, 0),
          outDeg.getOrElse(vid, 0),
          totDeg.getOrElse(vid, 0),
          cc.getOrElse(vid, vid),
          BigDecimal(pr.getOrElse(vid, 0.15)).setScale(4, BigDecimal.RoundingMode.HALF_UP).toDouble
        )
      }
    }

    val outDf = allMetrics.toSeq.toDF(
      "facility_id", "name", "type", "city", "hospital_group",
      "inDegree", "outDegree", "totalDegree", "component_id", "pagerank"
    )
    outDf.orderBy($"hospital_group", $"pagerank".desc).show(40, truncate = false)
    outDf.write.mode("overwrite").partitionBy("hospital_group").parquet(s"$goldRoot/graphx_metrics")

    spark.stop()
  }
}
