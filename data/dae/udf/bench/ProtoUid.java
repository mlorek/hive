package bench;

import org.apache.hadoop.hive.ql.exec.UDF;
import org.apache.hadoop.hive.ql.anon.proto.TestMessages;
import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.IntWritable;

/**
 * proto_uid(body) -> the userId decoded from a Protobuf Msg3 body.
 * Lets the Iceberg competitor filter the subject's rows the only way it
 * can on an opaque body: by decoding every body (a full scan with no
 * file-level pruning), in contrast to the §5 index ERASE uses.
 */
public class ProtoUid extends UDF {
  public IntWritable evaluate(final BytesWritable body) throws Exception {
    if (body == null) {
      return null;
    }
    final byte[] data = new byte[body.getLength()];
    System.arraycopy(body.getBytes(), 0, data, 0, body.getLength());
    return new IntWritable(TestMessages.Msg3.parseFrom(data).getUserId());
  }
}
