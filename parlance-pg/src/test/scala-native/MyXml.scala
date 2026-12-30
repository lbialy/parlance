import ma.chinespirit.parlance.pg.xml.XmlDbCodec

import scala.io.Source
import scala.xml.Elem
import scala.xml.parsing.ConstructingParser

case class MyXml(elem: Elem)

// As ../scala/MyXml.scala, but XML.loadString needs the JDK's SAX parser; ConstructingParser is written in Scala.
object MyXml:
  given XmlDbCodec[MyXml] with
    def encode(a: MyXml): String = a.elem.toString
    def decode(xml: String): MyXml =
      MyXml(ConstructingParser.fromSource(Source.fromString(xml), preserveWS = true).document().docElem.asInstanceOf[Elem])
