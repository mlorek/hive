package bench;

import org.apache.hadoop.hive.ql.exec.UDF;
import org.apache.hadoop.hive.ql.anon.convert.XmlBodyConverter;
import org.apache.hadoop.hive.ql.anon.utils.MessageUtils;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;

/**
 * gen_xml_body(userId) -> XML string Msg3 body (schema id 3) for the given
 * userId, from the same MessageUtils.createMsg3 fixture the unit tests use.
 */
public class GenXmlBody extends UDF {
  public Text evaluate(final IntWritable userId) {
    if (userId == null) {
      return null;
    }
    return new Text(XmlBodyConverter.serializeMsg(MessageUtils.createMsg3(userId.get(), 20)));
  }
}
