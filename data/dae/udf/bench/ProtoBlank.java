package bench;

import org.apache.hadoop.hive.ql.exec.UDF;
import org.apache.hadoop.hive.ql.anon.proto.TestMessages;
import org.apache.hadoop.io.BytesWritable;

/**
 * proto_blank(body) -> Protobuf Msg3 body with country/city/telephone blanked,
 * UNCONDITIONALLY. Used in the Iceberg/ACID UPDATE whose WHERE clause has
 * already filtered to the subject rows (proto_uid IN (...)), so a batch of N
 * subjects is anonymised in one pass without a per-id check.
 */
public class ProtoBlank extends UDF {
  public BytesWritable evaluate(final BytesWritable body) throws Exception {
    if (body == null) {
      return body;
    }
    final byte[] data = new byte[body.getLength()];
    System.arraycopy(body.getBytes(), 0, data, 0, body.getLength());
    final TestMessages.Msg3 anon = TestMessages.Msg3.parseFrom(data).toBuilder()
        .setCountry("").setCity("").setTelephone("").build();
    return new BytesWritable(anon.toByteArray());
  }
}
