// Copyright (c) 2023 -      bosonnetwork.io
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

use crate::internal::handshake::*;

        #[test]
fn test_friend_request() {
    let tm = 42_i64;
    let hello = Some("hello from the other side".to_string());
    let hs = Handshake::friend_request(hello.clone(), tm);

    assert_eq!(hs.timestamp, tm);
    assert_eq!(hs.body, Body::FriendRequest(hello.clone()));
    assert!(hs.from.is_none());

    let encoded = hs.serialize();
    let decoded = Handshake::parse(&encoded)
            .expect("friend request should deserialize");

    assert_eq!(decoded.timestamp, tm);
    assert_eq!(decoded.body, Body::FriendRequest(hello));
    assert!(decoded.from.is_none());
}

#[test]
fn test_friend_request_accept() {
    let tm = 43_i64;
    let session_key = vec![7_u8; 64];
    let hs = Handshake::friend_request_accept(session_key.clone(), tm);

    assert_eq!(hs.timestamp, tm);
    assert_eq!(hs.body, Body::FriendRequestAccept(session_key.clone()));
    assert!(hs.from.is_none());

    let encoded = hs.serialize();
    let decoded = Handshake::parse(&encoded)
            .expect("friend request accept should deserialize");

    assert_eq!(decoded.timestamp, tm);
    assert_eq!(decoded.body, Body::FriendRequestAccept(session_key));
    assert!(decoded.from.is_none());
}
