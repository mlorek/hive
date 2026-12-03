package bench;

import org.apache.hadoop.hive.ql.exec.UDF;
import org.apache.hadoop.hive.ql.anon.convert.MsgpackBodyConverter;
import org.apache.hadoop.hive.ql.anon.utils.MessageUtils;
import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.IntWritable;

/**
 * gen_msgpack_body(userId) -> binary MessagePack Msg3 body (schema id 3) for
 * the given userId, from the same MessageUtils.createMsg3 fixture the unit
 * tests use.
 */
public class GenMsgpackBody extends UDF {
  public BytesWritable evaluate(final IntWritable userId) {
    if (userId == null) {
      return null;
    }
    return new MsgpackBodyConverter().convertMessage(MessageUtils.createMsg3(userId.get(), 20));
  }
}
