package bench;

import org.apache.hadoop.hive.ql.exec.UDF;
import org.apache.hadoop.hive.ql.anon.convert.JsonBodyConverter;
import org.apache.hadoop.hive.ql.anon.utils.MessageUtils;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;

/**
 * gen_json_body(userId) -> JSON string Msg3 body (schema id 3) for the given
 * userId, built from the same MessageUtils.createMsg3 fixture the unit tests
 * use, so a format-matrix smoke can load every encoding from one fixture.
 */
public class GenJsonBody extends UDF {
  public Text evaluate(final IntWritable userId) {
    if (userId == null) {
      return null;
    }
    return new Text(JsonBodyConverter.serializeMsg(MessageUtils.createMsg3(userId.get(), 20)));
  }
}
