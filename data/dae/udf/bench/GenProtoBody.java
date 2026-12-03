package bench;

import org.apache.hadoop.hive.ql.exec.UDF;
import org.apache.hadoop.hive.ql.anon.utils.ProtoUtils;
import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.IntWritable;

/**
 * gen_proto_body(userId) -> binary Protobuf Msg3 body for the given userId.
 * Wraps the same ProtoUtils.createMsg3 that ProtobufGenerator uses, so the
 * archive can be bulk-loaded with PII-shaped Protobuf bodies via one INSERT.
 */
public class GenProtoBody extends UDF {
  public BytesWritable evaluate(final IntWritable userId) {
    if (userId == null) {
      return null;
    }
    final byte[] b = ProtoUtils.createMsg3(userId.get(), 20).toByteArray();
    return new BytesWritable(b);
  }
}
