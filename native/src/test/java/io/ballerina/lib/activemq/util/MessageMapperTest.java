/*
 * Copyright (c) 2026, WSO2 LLC. (http://www.wso2.com)
 *
 * WSO2 LLC. licenses this file to you under the Apache License,
 * Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package io.ballerina.lib.activemq.util;

import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

public class MessageMapperTest {

    // The messages Ballerina 2201.14.2's JSON and XML parsers and its conversion give for these failures.
    @DataProvider
    public Object[][] failures() {
        return new Object[][] {
                {"unrecognized token 'secretvalue' at line: 1 column: 33",
                        "unrecognized token at line: 1 column: 33"},
                {"unrecognized token 'hunter2's' at line: 1 column: 18",
                        "unrecognized token at line: 1 column: 18"},
                {"failed to parse xml: Unexpected character 's' (code 115) in epilog; expected '<'",
                        "failed to parse xml: Unexpected character in epilog; expected '<'"},
                // These quote no payload text, so they are kept as they are.
                {"expected ',' or '}' at line: 1 column: 28", "expected ',' or '}' at line: 1 column: 28"},
                {"failed to parse xml: Unexpected close tag </b>; expected </a>.",
                        "failed to parse xml: Unexpected close tag </b>; expected </a>."},
                {"{ballerina}ConversionError", "{ballerina}ConversionError"},
                // A conversion error's details quote each value it found. Everything from the first value on is left
                // out, since a value can look like the diagnostics after it; the first field and its type are kept.
                {"'map<anydata>' value cannot be converted to 'Account': \n\t\tfield 'password' in record 'Account' "
                        + "should be of type 'int', found '\"hunter2-secret\"'",
                        "'map<anydata>' value cannot be converted to 'Account': \n\t\tfield 'password' in record "
                                + "'Account' should be of type 'int'"},
                {"{\"message\":\"'map<json>' value cannot be converted to 'Account': \n\t\tfield 'password' in record "
                        + "'Account' should be of type 'int', found '\"it's-secret\"'\n\t\tfield 'user' in record "
                        + "'Account' should be of type 'string', found '1'\"}",
                        "{\"message\":\"'map<json>' value cannot be converted to 'Account': \n\t\tfield 'password' in "
                                + "record 'Account' should be of type 'int'\"}"},
                // A string value can contain a line break, which the details keep.
                {"{\"message\":\"'map<anydata>' value cannot be converted to 'Account': \n\t\tfield 'password' in "
                        + "record 'Account' should be of type 'int', found '\"line1-secret\nline2-...'\n\t\tfield "
                        + "'user' in record 'Account' should be of type 'string', found '1'\"}",
                        "{\"message\":\"'map<anydata>' value cannot be converted to 'Account': \n\t\tfield 'password' "
                                + "in record 'Account' should be of type 'int'\"}"},
                // Values that look like the next field's diagnostic, as Ballerina 2201.14 renders them.
                {"{\"message\":\"'map<anydata>' value cannot be converted to 'Account': \n\t\tfield 'code' in record "
                        + "'Account' should be of type 'int', found '\"start'\n\t\tfield 'x' ...'\"}",
                        "{\"message\":\"'map<anydata>' value cannot be converted to 'Account': \n\t\tfield 'code' in "
                                + "record 'Account' should be of type 'int'\"}"},
                {"{\"message\":\"'map<anydata>' value cannot be converted to 'Account': \n\t\tfield 'code' in record "
                        + "'Account' should be of type 'int', found '\"start'\n\t\tshould be of type SECRET...'\"}",
                        "{\"message\":\"'map<anydata>' value cannot be converted to 'Account': \n\t\tfield 'code' in "
                                + "record 'Account' should be of type 'int'\"}"},
                {"{\"message\":\"'map<anydata>' value cannot be converted to 'map<int>': \n\t\tmap field 'password' "
                        + "should be of type 'int', found '\"line1-secret\nline2-...'\"}",
                        "{\"message\":\"'map<anydata>' value cannot be converted to 'map<int>': \n\t\tmap field "
                                + "'password' should be of type 'int'\"}"},
        };
    }

    @Test(dataProvider = "failures")
    public void parseErrorsLeaveOutThePayloadText(String message, String expected) {
        assertEquals(MessageMapper.withoutPayloadText(message), expected);
    }

    @Test
    public void aMissingMessageStaysMissing() {
        assertNull(MessageMapper.withoutPayloadText(null));
    }
}
