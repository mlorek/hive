package bench;

import org.apache.hadoop.hive.ql.exec.UDF;
import org.apache.hadoop.hive.ql.anon.convert.AvroBodyConverter;
import org.apache.hadoop.hive.ql.anon.utils.AvroUtils;
import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.IntWritable;

/**
 * gen_avro_body(userId) -> binary Avro Msg3 body (schema id 3) for the given
 * userId, from the same AvroUtils.createMsg3 fixture the unit tests use.
 */
public class GenAvroBody extends UDF {
  public BytesWritable evaluate(final IntWritable userId) {
    if (userId == null) {
      return null;
    }
    return new AvroBodyConverter().convertMessage(AvroUtils.createMsg3(userId.get(), 20));
  }
}
