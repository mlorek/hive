package bench;

import org.apache.hadoop.hive.ql.exec.UDF;
import org.apache.hadoop.hive.ql.anon.proto.TestMessages;
import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.IntWritable;

/**
 * proto_anon(body, subjectId) -> Protobuf Msg3 body with the §5 erasure rules
 * applied (country/city/telephone blanked) when its userId matches subjectId,
 * otherwise the body unchanged. Mirrors what ERASE FROM TABLE does, so a Hive
 * UPDATE on an Iceberg table can be compared like-for-like.
 */
public class ProtoAnon extends UDF {
  public BytesWritable evaluate(final BytesWritable body, final IntWritable subjectId) throws Exception {
    if (body == null || subjectId == null) {
      return body;
    }
    final byte[] data = new byte[body.getLength()];
    System.arraycopy(body.getBytes(), 0, data, 0, body.getLength());
    final TestMessages.Msg3 msg = TestMessages.Msg3.parseFrom(data);
    if (msg.getUserId() != subjectId.get()) {
      return body;
    }
    final TestMessages.Msg3 anon = msg.toBuilder()
        .setCountry("").setCity("").setTelephone("").build();
    return new BytesWritable(anon.toByteArray());
  }
}
