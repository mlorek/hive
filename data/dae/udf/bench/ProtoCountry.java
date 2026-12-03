package bench;

import org.apache.hadoop.hive.ql.exec.UDF;
import org.apache.hadoop.hive.ql.anon.proto.TestMessages;
import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.Text;

/**
 * proto_country(body) -> "userId:country" decoded from a Protobuf Msg3 body.
 * Used only to verify anonymisation (the country field reads back empty after
 * ERASE / proto_anon).
 */
public class ProtoCountry extends UDF {
  public Text evaluate(final BytesWritable body) throws Exception {
    if (body == null) {
      return null;
    }
    final byte[] data = new byte[body.getLength()];
    System.arraycopy(body.getBytes(), 0, data, 0, body.getLength());
    final TestMessages.Msg3 msg = TestMessages.Msg3.parseFrom(data);
    return new Text(msg.getUserId() + ":[" + msg.getCountry() + "]");
  }
}
