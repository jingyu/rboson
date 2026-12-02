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

use std::{
    collections::{HashMap, HashSet},
    time::{Duration, SystemTime},
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
};
use serde_cbor::Value;
use log::{warn, info, debug, error};

use super::mqtt;

pub(crate) use boson_api::{
    Result,
    errors::{ArgumentError, StateError},
    signature,
    CryptoIdentity,
    Id,
    Identity,
};
use crate::{
    ChannelHandler,
    channel::{Permission, Role},
    contact::{Contact, ContactType, ContactHandler},
    content_disposition::ContentDisposition,
    content_type,
    errors::{
        AuthenticationError,
        EncodingError,
    },
    message::MessageType,
    MessageBuilderHandler,
    session_info::SessionInfo,
    FriendRequestHandler,
    InviteTicket,
    Message,
    MessageOriginated,
};
use crate::internal::{
    ChannelSessionKeyRotation,
    ContactMutation,
    ContentFormat,
    ChannelInfoUpdate,
    PhotonFriendRequest,
    NewChannelInfo,
    PhotonChannel,
    PhotonContact,
    PhotonContent,
    PhotonMessage,
    PhotonConversation,
    PhotonFriend,
    SessionContext,
    handshake::Handshake,
};
use crate::rpc::{
    response,
    error::RPCError,
    request::RPCRequest,
};
use super::{
    mqtt::ClientHandle,
    RpcServer,
    RPC_TIMEOUT
};

impl RpcServer {
    pub(crate) async fn get_conversation(
        &self,
        id: &Id,
    ) -> Result<Option<PhotonConversation>> {
        Ok(self.conversation(id).await)
    }

    pub(crate) async fn get_conversation_list(
        &self,
    ) -> Result<Vec<PhotonConversation>> {
        Ok(self.conversations().await)
    }

    pub(crate) async fn remove_conversation(&self, id: &Id) -> Result<()> {
        self.repository
            .borrow_mut()
            .remove_messages_in_conversation(id)
            .map(|_| ())
    }

    pub(crate) async fn remove_conversation_list(&self, ids: &[Id]) -> Result<()> {
        for id in ids {
            self.remove_conversation(id).await?;
        }
        Ok(())
    }

    /// Reads a page of history. Not implemented yet.
    pub(crate) async fn get_messages_until(
        &self,
        conversation_id: Id,
        until: Option<i64>,
        limit: i32,
        offset: usize,
    ) -> Result<Vec<PhotonMessage>> {
        if limit <= 0 {
            return Err(ArgumentError::new("limit must be positive").into());
        }
        let limit = limit as usize;
        self.repository.borrow_mut().messages_before(
            &conversation_id,
            until.unwrap_or(i64::MAX),
            limit,
            offset,
        )
    }

    pub(crate) async fn get_messages_in_range(
        &self,
        conversation_id: Id,
        begin: i64,
        end: i64,
    ) -> Result<Vec<PhotonMessage>> {
        if begin > end {
            return Err(ArgumentError::new(
                "begin must be less than or equal to end").into());
        }
        self.repository
            .borrow_mut()
            .messages_in_range(&conversation_id, begin, end)
    }

    /// Removes a message. Not implemented yet.
    pub(crate) async fn _remove_message(&self, message_id: i64) -> Result<()> {
        self.repository.borrow_mut().remove_message(message_id)?;
        Ok(())
    }

    /// Removes messages by id. Not implemented yet.
    pub(crate) async fn remove_messages_by_ids(&self, message_ids: &[i64]) -> Result<()> {
        self.repository.borrow_mut().remove_messages(message_ids)?;
        Ok(())
    }

    /// Clears a conversation's history. Not implemented yet.
    pub(crate) async fn remove_messages_by_conversation(
        &self,
        conversation_id: &Id,
    ) -> Result<()> {
        self.repository
            .borrow_mut()
            .remove_messages_in_conversation(conversation_id)?;
        Ok(())
    }

    pub(crate) async fn get_sessions(&self) -> Result<Vec<SessionInfo>> {
        let request = RPCRequest::list_sessions(0);
        let result = self.send_rpccall(self.peer_id(), request).await?;
        let response::Value::SessionList(sessions) = result else {
            return Err(EncodingError::new(
                "RPC result is not a session list").into());
        };
        Ok(sessions)
    }

    pub(crate) async fn revoke_session(&self, device_id: &Id) -> Result<()> {
        if device_id == self.device_id() {
            return Err(ArgumentError::new(
                "Cannot revoke the current session").into());
        }

        let request = RPCRequest::revoke_session(0, *device_id);
        let result = self.send_rpccall(self.peer_id(), request).await?;
        let response::Value::SessionRevoke(_) = result else {
            return Err(EncodingError::new(
                "RPC result is not a session revoke response").into());
        };
        Ok(())
    }

    pub(crate) async fn send_friend_request(
        &self,
        user_id: &Id,
        hello: Option<String>
    ) -> Result<()> {
        if user_id == self.user_identity.id() {
            return Err(ArgumentError::new(
                "Cannot send a friend request to yourself").into());
        }

        let timestamp = self.origin_timestamp();
        let handshake = Handshake::friend_request(hello.clone(), timestamp);
        let payload = handshake.serialize();
        let request = PhotonFriendRequest::new(
            *user_id,
            *self.user_identity.id(),
            hello,
            timestamp,
        );
        let message = PhotonMessage::outgoing(
            PhotonMessage::message_id(self.device_id(), timestamp)?,
            *user_id,
            MessageType::Handshake,
            timestamp,
            Value::Bytes(payload),
        );

        info!("Sending friend request to {user_id}");
        if let Err(error) = self.send_message_internal(message).await {
            error!("Failed to send friend request to {user_id}: {error}");
            return Err(error);
        }

        if let Err(error) = self.put_friend_request(&request) {
            warn!("Failed to cache pending friend request: {error}");
            self.contact_sync_needed.set(true);
        }
        info!("Friend request successfully sent to {user_id}");
        Ok(())
    }

    pub(crate) async fn accept_friend_request(&self, user_id: &Id) -> Result<()> {
        let Some(mut request) = self.friend_request(user_id) else {
            return Err(StateError::new(
                format!("No friend request found from {user_id}")));
        };
        if request.initiator_id() == self.user_id() {
            return Err(StateError::new(
                "Can not accept the friend request from yourself"));
        }
        if request.is_accepted() {
            return Err(StateError::new(
                "Friend request has already been accepted"));
        }
        if request.is_expired() {
            return Err(StateError::new("Friend request has expired"));
        }
        if self.get_contact(user_id).await
            .is_some_and(|contact| {
                contact.is_blocked() || contact.contact_type() == ContactType::Channel
            })
        {
            return Err(StateError::new(
                "Cannot accept a friend request from a blocked user or channel",
            ));
        }

        let session_key = signature::KeyPair::random();
        let session_sk = session_key.private_key().as_bytes().to_vec();
        let session_identity = CryptoIdentity::from(session_key);
        let encrypted_session_key = self.self_context
            .borrow_mut()
            .encrypt_into(&session_sk)
            .map_err(|error| StateError::new(
                &format!("Failed to encrypt session key: {error}")))?;

        let timestamp = self.origin_timestamp();
        let handshake = Handshake::friend_request_accept(session_sk, timestamp);
        let message = PhotonMessage::outgoing(
            PhotonMessage::message_id(self.device_id(), timestamp)?,
            *user_id,
            MessageType::Handshake,
            timestamp,
            Value::Bytes(handshake.serialize()),
        );

        debug!("Sending friend request acceptance to {user_id}");
        if let Err(error) = self.send_message_internal(message).await {
            error!("Failed to send friend request accept to {user_id}: {error}");
            return Err(error.into());
        }
        debug!("Friend request acceptance successfully sent to {user_id}");

        let now = boson_api::as_ms!(SystemTime::now()) as i64;
        request.accept(now);
        if let Err(error) = self.put_friend_request(&request) {
            warn!("Failed to cache accepted friend request: {error}");
            self.contact_sync_needed.set(true);
        }
        debug!("Friend request accepted, adding to contacts");

        if let Err(error) = self
            .add_friend_internal(*user_id, encrypted_session_key, None)
            .await
        {
            warn!("Failed to add accepted friend {user_id} locally: {error}");
            self.contact_sync_needed.set(true);
        }
        self.session_contexts.lock().unwrap().insert(
            *user_id,
            self.session_context(*user_id, session_identity, false),
        );
        Ok(())
    }

    pub(crate) fn friend_request(&self, id: &Id) -> Option<PhotonFriendRequest> {
        self.repository
            .borrow_mut()
            .load_friend_request(id)
            .unwrap_or_default()
    }

    pub(crate) fn friend_requests(&self) -> Vec<PhotonFriendRequest> {
        self.repository
            .borrow_mut()
            .load_friend_requests()
            .unwrap_or_default()
    }

    pub(crate) fn remove_friend_request(&self, user_id: &Id) -> Result<()> {
        self.repository
            .borrow_mut()
            .remove_friend_request(user_id)
            .map(|_| ())
    }

    pub(crate) fn remove_friend_requests(&self, user_ids: &[Id]) -> Result<()> {
        for user_id in user_ids {
            self.remove_friend_request(user_id)?;
        }
        Ok(())
    }

    pub(crate) async fn add_friend(
        &self,
        user_id: Id,
        session_key: Vec<u8>,
        remark: Option<String>,
    ) -> Result<()> {
        if &user_id == self.user_id() {
            return Err(ArgumentError::new(
                "Cannot add yourself as a friend").into());
        }
        let session_identity = CryptoIdentity::try_from(session_key.as_slice())
            .map_err(|error| ArgumentError::new(
                format!("Invalid friend session key: {error}")))?;

        let encrypted_session_key = self.self_context
            .borrow_mut()
            .encrypt_into(session_key.as_slice())
            .map_err(|error| StateError::new(
                &format!("Failed to encrypt session key: {error}")))?;

        self.session_contexts.lock().unwrap().insert(
            user_id,
            self.session_context(user_id, session_identity, false),
        );
        if let Err(error) = self
            .add_friend_internal(user_id, encrypted_session_key, remark)
            .await
        {
            self.session_contexts.lock().unwrap().remove(&user_id);
            return Err(error);
        }
        Ok(())
    }

    pub(super) async fn add_friend_internal(
        &self,
        id: Id,
        session_key: Vec<u8>,
        remark: Option<String>
    ) -> Result<()> {
        let revision = self.contacts_revision.get();

        if let Some(existing) = self.get_contact(&id).await {
            if existing.contact_type() == ContactType::Auto {
                // A user known only as an AUTO contact becomes the friend in place,
                // keeping the existing remark/tags/muted/blocked state.
                let now = boson_api::as_ms!(SystemTime::now()) as i64;
                let contact = existing.edit()
                    .set_session_key(Some(session_key))
                    .set_remark(remark.or(existing.remark))
                    .set_updated_at(now.max(existing.updated_at))
                    .set_revision(revision)
                    .build();
                let friend = PhotonFriend::from(PhotonContact::from_contact(&contact));
                let mutation = ContactMutation::update(revision, friend.to_opaque(self.self_context.clone())?);
                return self.add_friend_internal_with_mutation(friend, mutation).await;
            }
        }

        let friend = PhotonFriend::create(id, session_key, remark);
        let mutation = ContactMutation::add(revision, friend.to_opaque(self.self_context.clone())?);
        self.add_friend_internal_with_mutation(friend, mutation).await
    }

    async fn add_friend_internal_with_mutation(
        &self,
        mut friend: PhotonFriend,
        mutation: ContactMutation,
    ) -> Result<()> {
        let request = RPCRequest::contact_mutate(0, mutation);
        let response = self.send_rpccall(self.peer_id(), request).await?;
        let response::Value::ContactMutate(revision) = response else {
            return Err(ArgumentError::new("Unexpected response type").into());
        };

        friend.set_revision(revision);
        self.contacts_revision.set(revision);
        if let Err(error) = self.put_contact(friend.contact()).await {
            warn!("Failed to cache added friend: {error}");
            self.contact_sync_needed.set(true);
        }
        Ok(())
    }

    /// Blocks a user by marking their contact as blocked and syncing the change.
    pub(crate) async fn block_user(&self, user_id: &Id) -> Result<Contact> {
        if user_id == self.user_id() {
            return Err(ArgumentError::new("Cannot block yourself").into());
        }

        let revision = self.contacts_revision.get();
        let now = boson_api::as_ms!(SystemTime::now()) as i64;
        let (mut contact, mutation) = if let Some(existing) = self.get_contact(user_id).await {
            if existing.contact_type() == ContactType::Channel {
                return Err(ArgumentError::new(format!(
                    "Not a user: {user_id} is a channel"
                )).into());
            }
            if existing.is_blocked() {
                // Already blocked locally: keep the operation idempotent.
                self.blocked_contacts.lock().unwrap().insert(*user_id);
                return Ok(Box::new(existing) as Contact);
            }

            let blocked = existing.edit()
                .set_blocked(true)
                .set_updated_at(now.max(existing.updated_at))
                .set_revision(revision)
                .build();
            let contact = PhotonContact::from_contact(&blocked);
            let opaque = contact.to_opaque_document(&self.user_identity)?;
            let mutation = ContactMutation::update(revision, opaque);
            (contact, mutation)
        } else {
            // Not a contact: an AUTO contact carries the blocked state. It has no
            // session key, so it can never be mistaken for a friend.
            let blocked = PhotonContact::new(*user_id, ContactType::Auto, now)
                .edit()
                .set_blocked(true)
                .set_updated_at(now)
                .set_revision(revision)
                .build();
            let contact = PhotonContact::from_contact(&blocked);
            let opaque = contact.to_opaque_document(&self.user_identity)?;
            let mutation = ContactMutation::add(revision, opaque);
            (contact, mutation)
        };

        let confirmed = self.submit_contact_mutation(mutation).await?;

        contact.set_revision(confirmed);
        if let Err(error) = self.put_contact(&contact).await {
            warn!("Failed to cache blocked contact: {error}");
            self.contact_sync_needed.set(true);
        }
        self.blocked_contacts.lock().unwrap().insert(*user_id);
        Ok(Box::new(contact) as Contact)
    }

    async fn submit_contact_mutation(&self, mutation: ContactMutation) -> Result<i32> {
        let request = RPCRequest::contact_mutate(0, mutation);
        let response = self.send_rpccall(self.peer_id(), request).await?;
        let response::Value::ContactMutate(confirmed) = response else {
            return Err(EncodingError::new(
                "RPC result is not a contact revision").into());
        };
        if confirmed < self.contacts_revision.get() {
            return Err(StateError::new(
                "Contact mutation revision is outdated").into());
        }
        self.contacts_revision.set(confirmed);
        Ok(confirmed)
    }

    fn remove_contacts_cache(&self, revision: i32, contact_ids: &[Id]) {
        if let Err(error) = self.repository
            .borrow_mut()
            .remove_contacts(revision, contact_ids)
        {
            warn!("Failed to remove contacts from repository: {error}");
            self.contact_sync_needed.set(true);
        }
        for contact_id in contact_ids {
            if let Err(error) = self
                .repository
                .borrow_mut()
                .remove_channel(revision, contact_id)
            {
                warn!("Failed to remove channel {contact_id} from repository: {error}");
                self.contact_sync_needed.set(true);
            }
            self.session_contexts.lock().unwrap().remove(contact_id);
            self.blocked_contacts.lock().unwrap().remove(contact_id);
        }
    }

    fn clear_contacts_cache(&self, revision: i32) {
        if let Err(error) = self.repository.borrow_mut().clear_contacts(revision) {
            warn!("Failed to clear contacts from repository: {error}");
            self.contact_sync_needed.set(true);
        }
        self.session_contexts.lock().unwrap().clear();
        self.blocked_contacts.lock().unwrap().clear();
    }

    pub(crate) async fn create_channel(&self, mut nci: NewChannelInfo) -> Result<PhotonChannel> {
        let session_sk = nci.session_key().to_vec();
        let session_identity = CryptoIdentity::try_from(session_sk.as_slice())
            .map_err(|error| ArgumentError::new(
                format!("Invalid channel session key: {error}")))?;
        let encrypted_sk = self.self_context
            .borrow_mut()
            .encrypt_into(nci.session_key())
            .map_err(|error| EncodingError::new(
                format!("Failed to encrypt session key: {error}")))?;
        nci.updated_encrypted_key(encrypted_sk);

        let request = RPCRequest::create_channel(0, nci);
        let result = self.send_rpccall(self.peer_id(), request).await?;
        let response::Value::ChannelCreate(ci) = result else {
            return Err(EncodingError::new("RPC result is not channel info").into());
        };
        if ci.session_id() != session_identity.id() {
            return Err(EncodingError::new(
                "Channel session ID does not match the created session key").into());
        }

        let mut channel = PhotonChannel::from(
            &ci,
            ci.session_key().map(|key| key.to_vec()),
        );
        self.install_channel_session(*channel.id(), session_identity);
        self.register_channel_contact(&mut channel).await;
        Ok(channel)
    }

    pub(crate) async fn delete_channel(&self, channel_id: &Id) -> Result<()> {
        let channel = self.require_channel(channel_id)?;
        self.require_channel_owner(&channel)?;

        let request = RPCRequest::delete_channel(0);
        let result = self.send_rpccall(channel_id, request).await?;
        let response::Value::ChannelDelete(_) = result else {
            return Err(EncodingError::new(
                "The response is not for delete channel RPC").into());
        };

        self.remove_channel_contact(channel_id).await;
        Ok(())
    }

    pub(crate) async fn join_channel(&self, ticket: InviteTicket) -> Result<PhotonChannel> {
        if !ticket.is_genuine() {
            return Err(ArgumentError::new("Invite ticket is not genuine").into());
        }
        if ticket.is_expired() {
            return Err(ArgumentError::new("Invite ticket is expired").into());
        }
        if !ticket.invitee().is_some_and(|id| id == self.user_id()) {
            return Err(ArgumentError::new(
                "Invite ticket is not for this user, only invitee can join the channel"
            ).into());
        }

        let session_sk = if ticket.is_named_ticket() {
            self.user_identity.decrypt_into(
                ticket.inviter(),
                ticket.session_key(),
            ).map_err(|_| ArgumentError::new("Invalid session key"))?
        } else {
            ticket.session_key().to_vec()
        };
        let session_key = signature::KeyPair::try_from(session_sk.as_slice())
            .map_err(|_| ArgumentError::new("Invalid session key"))?;
        let session_id = Id::from(session_key.public_key());
        if ticket.session_id() != &session_id {
            return Err(ArgumentError::new(
                "Invitation session key does not match session ID").into());
        }

        self.self_context.borrow_mut().reset_nonce();
        let encrypted_sk = self.self_context
            .borrow_mut()
            .encrypt_into(&session_sk)
            .map_err(|error| EncodingError::new(
                format!("Failed to encrypt session key: {error}")))?;
        let revised = ticket.revise(encrypted_sk);
        let session_identity = CryptoIdentity::from(session_key);

        if let Some(channel) = self.get_channel(ticket.channel_id()) {
            if channel.has_session_key() && channel.has_member(self.user_id()) {
                return Err(StateError::new("Already joined the channel").into());
            }
        }

        let request = RPCRequest::join_channel(0, revised);
        let result = match self.send_rpccall(ticket.channel_id(), request).await {
            Ok(result) => result,
            Err(error) => {
                // The join may still have succeeded when the RPC response is lost;
                // the channel-join notification carries the local state.
                if let Some(channel) = self.get_channel(ticket.channel_id()) {
                    if channel.has_member(self.user_id()) {
                        self.install_channel_session(*channel.id(), session_identity);
                        return Ok(channel);
                    }
                }
                return Err(error);
            }
        };
        let response::Value::ChannelJoin(ci) = result else {
            return Err(EncodingError::new("RPC result is not channel info").into());
        };
        if ci.session_key().is_none() {
            return Err(EncodingError::new(
                "Invalid channel info: session key is missing").into());
        }
        if ci.channel_id() != ticket.channel_id() {
            return Err(EncodingError::new(
                "Channel ID in response does not match invitation").into());
        }
        if ci.session_id() != &session_id {
            return Err(EncodingError::new(
                "Channel session ID does not match invitation").into());
        }

        let mut channel = PhotonChannel::from(
            &ci,
            ci.session_key().map(|key| key.to_vec()),
        );
        self.install_channel_session(*channel.id(), session_identity);
        self.register_channel_contact(&mut channel).await;
        Ok(channel)
    }

    pub(crate) async fn leave_channel(&self, channel_id: &Id) -> Result<()> {
        let channel = self.require_channel(channel_id)?;
        if channel.owner() == self.user_id() {
            return Err(StateError::new("The owner cannot leave the channel").into());
        }

        let request = RPCRequest::leave_channel(0);
        let result = self.send_rpccall(channel_id, request).await?;
        let response::Value::ChannelLeave(_) = result else {
            return Err(EncodingError::new(
                "RPC result is not channel leave response").into());
        };

        self.remove_channel_contact(channel_id).await;
        Ok(())
    }

    fn require_channel(&self, channel_id: &Id) -> Result<PhotonChannel> {
        self.get_channel(channel_id).ok_or_else(|| {
            StateError::new(format!("Channel {channel_id} does not exist")).into()
        })
    }

    fn require_channel_owner(&self, channel: &PhotonChannel) -> Result<()> {
        if channel.owner() != self.user_id() {
            return Err(StateError::new(
                "Only the owner can perform this operation").into());
        }
        Ok(())
    }

    fn install_channel_session(&self, channel_id: Id, session_identity: CryptoIdentity) {
        self.session_contexts.lock().unwrap().insert(
            channel_id,
            self.session_context(channel_id, session_identity, true),
        );
    }

    async fn register_channel_contact(&self, channel: &mut PhotonChannel) {
        // Save locally first so the channel is usable before cross-device sync completes.
        if let Err(error) = self.put_channel(channel) {
            warn!("Failed to cache new channel: {error}");
            self.contact_sync_needed.set(true);
        }

        let opaque = channel.to_opaque(channel.serialize());
        let mutation = ContactMutation::add(self.contacts_revision.get(), opaque);
        match self.submit_contact_mutation(mutation).await {
            Ok(revision) => {
                channel.set_revision(revision);
                if let Err(error) = self.put_channel(channel) {
                    warn!("Failed to cache channel contact: {error}");
                    self.contact_sync_needed.set(true);
                }
            }
            Err(error) => {
                warn!("Failed to sync channel contact: {error}");
                self.contact_sync_needed.set(true);
            }
        }
    }

    async fn remove_channel_contact(&self, channel_id: &Id) {
        let mutation = ContactMutation::remove(
            self.contacts_revision.get(),
            vec![*channel_id],
        );
        if let Err(error) = self.submit_contact_mutation(mutation).await {
            warn!("Failed to sync channel contact removal: {error}");
            self.contact_sync_needed.set(true);
        }
        self.remove_contact(channel_id).await;
    }

    pub(crate) async fn create_invite_ticket(
        &self,
        channel_id: &Id,
        invitee: Option<Id>,
    ) -> Result<InviteTicket> {
        let channel = self.require_channel(channel_id)?;
        let Some(member) = channel.member(self.user_id()) else {
            return Err(StateError::new("Not a member of the channel").into());
        };
        if let Some(ref invitee) = invitee {
            if channel.has_member(invitee) {
                return Err(ArgumentError::new(
                    "The invitee is already a channel member").into());
            }
        }
        match channel.permission() {
            Permission::Public | Permission::MemberInvite => {
                if member.is_banned() {
                    return Err(StateError::new(
                        "You are banned from the channel").into());
                }
            }
            Permission::ModeratorInvite => {
                if !member.is_moderator() && !member.is_owner() {
                    return Err(StateError::new(
                        "You are not a moderator of the channel").into());
                }
            }
            Permission::OwnerInvite => {
                if !member.is_owner() {
                    return Err(StateError::new(
                        "Insufficient permission: only the channel owner can invite").into());
                }
            }
        }

        self.self_context.borrow_mut().reset_nonce();
        let session_sk = self.self_context
            .borrow_mut()
            .decrypt_into(channel.session_key())?;
        let session_key = signature::KeyPair::try_from(session_sk.as_slice())
            .map_err(|error| EncodingError::new(
                format!("Failed to create session key: {error}")))?;
        let session_id = Id::from(session_key.public_key());
        let session_sk = if let Some(ref invitee) = invitee {
            self.user_identity.encrypt_into(invitee, session_sk.as_slice())?
        } else {
            session_sk
        };

        InviteTicket::create(
            &self.user_identity,
            *channel_id,
            session_id,
            invitee,
            boson_api::as_ms!(
                SystemTime::now() + Duration::from_millis(InviteTicket::DEFAULT_EXPIRATION_MS)
            ) as i64,
            session_sk,
        ).map_err(Into::into)
    }

    pub(crate) async fn transfer_channel_ownership(
        &self,
        channel_id: &Id,
        new_owner: Id,
    ) -> Result<()> {
        let mut channel = self.require_channel(channel_id)?;
        if channel.owner() != self.user_id() {
            return Err(StateError::new(
                "Only the channel owner can transfer ownership").into());
        }
        channel.try_load_members()?;

        let Some(target) = channel.member(&new_owner) else {
            return Err(StateError::new(
                "New owner is not a member of the channel").into());
        };
        if target.is_banned() {
            return Err(StateError::new(
                "New owner is banned from the channel").into());
        }
        if &new_owner == channel.owner() {
            return Err(ArgumentError::new(
                "The new owner is already the channel owner").into());
        }

        let request = RPCRequest::transfer_channel_ownership(0, new_owner);
        let result = self.send_rpccall(channel_id, request).await?;
        let response::Value::ChannelOwnershipTransfer(_) = result else {
            return Err(StateError::new(
                "Unexpected response for channel ownership transfer").into());
        };

        let updated = channel.edit_channel()
            .set_owner(new_owner)
            .build();
        if let Err(error) = self.repository
            .borrow_mut()
            .put_channel_locally(&updated)
        {
            warn!("Failed to cache transferred channel owner: {error}");
            self.contact_sync_needed.set(true);
        }
        Ok(())
    }

    pub(crate) async fn rotate_channel_session_key(
        &self,
        channel_id: Id,
        session_key: Option<Vec<u8>>,
    ) -> Result<()> {
        let channel = self.require_channel(&channel_id)?;
        if channel.owner() != self.user_id() {
            return Err(StateError::new(
                "Only the channel owner can rotate the session key").into());
        }

        let keypair = match session_key {
            Some(bytes) => signature::KeyPair::try_from(bytes.as_slice())
                .map_err(|_| ArgumentError::new("Invalid session key"))?,
            None => signature::KeyPair::random(),
        };
        let encrypted_key = {
            let mut sessions = self.session_contexts.lock().unwrap();
            let current_session = sessions
                .get_mut(&channel_id)
                .ok_or_else(|| StateError::new("Channel session key is missing"))?;
            current_session
                .tx_crypto_context()?
                .encrypt_into(keypair.private_key().as_ref())?
        };
        let session_id = Id::from(keypair.public_key());
        self.self_context.borrow_mut().reset_nonce();
        let stored_key = self.self_context
            .borrow_mut()
            .encrypt_into(keypair.private_key().as_ref())
            .map_err(|error| EncodingError::new(
                format!("Failed to encrypt session key: {error}")))?;
        let rotation = ChannelSessionKeyRotation::new(session_id, encrypted_key);
        let session_identity = CryptoIdentity::from(keypair);

        let request = RPCRequest::rotate_channel_session_key(0, rotation);
        let result = self.send_rpccall(&channel_id, request).await?;
        let response::Value::ChannelSessionKeyRotate(_) = result else {
            return Err(StateError::new(
                "Unexpected response for rotate_channel_session_key").into());
        };

        let updated = channel.edit_channel()
            .set_session_key(stored_key)
            .build();
        self.install_channel_session(channel_id, session_identity);
        if let Err(error) = self.put_channel(&updated) {
            warn!("Failed to cache rotated channel session: {error}");
            self.contact_sync_needed.set(true);
        }
        Ok(())
    }

    pub(crate) async fn update_channel_info(&self, channel: PhotonChannel) -> Result<()> {
        let origin = self.require_channel(channel.id())?;
        if origin.owner() != self.user_id() {
            return Err(StateError::new(
                "Only the channel owner can update channel information").into());
        }
        if origin == channel {
            return Err(ArgumentError::new(
                "Channel information has not changed").into());
        }

        let mut changes = ChannelInfoUpdate::new();
        if origin.permission() != channel.permission() {
            changes = changes.set_permission(channel.permission());
        }
        if origin.name() != channel.name() {
            changes = changes.set_name(channel.name().map(ToString::to_string));
        }
        if origin.notice().as_deref() != channel.notice() {
            changes = changes.set_notice(channel.notice().map(ToString::to_string));
        }
        if origin.is_announced() != channel.is_announced() {
            changes = changes.set_announce(channel.is_announced());
        }

        if changes.is_empty() {
            return Err(ArgumentError::new(
                "Channel information has not changed").into());
        }

        let request = RPCRequest::update_channel_info(0, changes);
        let result = self.send_rpccall(channel.id(), request).await?;
        let response::Value::ChannelInfoUpdate(_) = result else {
            return Err(StateError::new(
                "Unexpected response for update_channel_info").into());
        };

        if let Err(error) = self.repository
            .borrow_mut()
            .put_channel_locally(&channel)
        {
            warn!("Failed to cache updated channel information: {error}");
            self.contact_sync_needed.set(true);
        }
        Ok(())
    }

    pub(crate) async fn set_channel_members_role(
        &self,
        channel_id: &Id,
        members: Vec<Id>,
        role: Role,
    ) -> Result<()> {
        if members.is_empty() {
            return Err(ArgumentError::new("No members specified").into());
        }
        if role == Role::Owner || role == Role::Banned {
            return Err(ArgumentError::new(
                "Owner and Banned roles cannot be assigned").into());
        }

        let mut channel = self.require_channel(channel_id)?;
        self.require_channel_moderator(&mut channel)?;

        let request = RPCRequest::update_channel_members_role(0, members, role);
        let result = self.send_rpccall(channel_id, request).await?;
        let response::Value::ChannelMembersRoleUpdate(ids) = result else {
            return Err(StateError::new(
                "Unexpected response for update_channel_members_role").into());
        };

        if !ids.is_empty() {
            channel.invalidate_members();
            if let Err(error) = self.repository
                .borrow_mut()
                .update_channel_members_role(channel_id, &ids, role as i32)
            {
                warn!("Failed to cache channel member roles: {error}");
                self.contact_sync_needed.set(true);
            }
        }
        Ok(())
    }

    pub(crate) async fn ban_channel_members(
        &self,
        channel_id: &Id,
        members: Vec<Id>
    ) -> Result<()> {
        if members.is_empty() {
            return Err(ArgumentError::new("No members specified").into());
        }

        let mut channel = self.require_channel(channel_id)?;
        self.require_channel_moderator(&mut channel)?;

        let request = RPCRequest::ban_channel_members(0, members);
        let result = self.send_rpccall(channel_id, request).await?;
        let response::Value::ChannelMembersBan(ids) = result else {
            return Err(StateError::new(
                "Unexpected response for ban_channel_members").into());
        };

        if !ids.is_empty() {
            channel.invalidate_members();
            if let Err(error) = self.repository
                .borrow_mut()
                .update_channel_members_role(channel_id, &ids, Role::Banned as i32)
            {
                warn!("Failed to cache banned channel members: {error}");
                self.contact_sync_needed.set(true);
            }
        }
        Ok(())
    }

    pub(crate) async fn unban_channel_members(
        &self,
        channel_id: &Id,
        members: Vec<Id>,
    ) -> Result<()> {
        if members.is_empty() {
            return Err(ArgumentError::new("No members specified").into());
        }

        let mut channel = self.require_channel(channel_id)?;
        self.require_channel_moderator(&mut channel)?;

        let request = RPCRequest::unban_channel_members(0, members);
        let result = self.send_rpccall(channel_id, request).await?;
        let response::Value::ChannelMembersUnban(ids) = result else {
            return Err(StateError::new(
                "Unexpected response for unban_channel_members").into());
        };

        if !ids.is_empty() {
            channel.invalidate_members();
            if let Err(error) = self.repository
                .borrow_mut()
                .update_channel_members_role(channel_id, &ids, Role::Member as i32)
            {
                warn!("Failed to cache unbanned channel members: {error}");
                self.contact_sync_needed.set(true);
            }
        }
        Ok(())
    }

    pub(crate) async fn remove_channel_members(
        &self,
        channel_id: &Id,
        members: Vec<Id>,
    ) -> Result<()> {
        if members.is_empty() {
            return Err(ArgumentError::new("No members specified").into());
        }

        let mut channel = self.require_channel(channel_id)?;
        self.require_channel_moderator(&mut channel)?;

        let request = RPCRequest::remove_channel_members(0, members);
        let result = self.send_rpccall(channel_id, request).await?;
        let response::Value::ChannelMembersRemove(ids) = result else {
            return Err(StateError::new(
                "Unexpected response for remove_channel_members").into());
        };

        if !ids.is_empty() {
            channel.invalidate_members();
            if let Err(error) = self.repository
                .borrow_mut()
                .remove_channel_members(channel_id, &ids)
            {
                warn!("Failed to cache removed channel members: {error}");
                self.contact_sync_needed.set(true);
            }
        }
        Ok(())
    }

    fn require_channel_moderator(&self, channel: &mut PhotonChannel) -> Result<()> {
        channel.try_load_members()?;
        let Some(member) = channel.member(self.user_id()) else {
            return Err(StateError::new("Not a member of the channel").into());
        };
        if !member.is_owner() && !member.is_moderator() {
            return Err(StateError::new(
                "Only a channel owner or moderator").into());
        }
        Ok(())
    }

    pub(crate) async fn get_contact(&self, id: &Id) -> Option<PhotonContact> {
        self.repository.borrow_mut().contact(id).ok().flatten()
    }

    pub(crate) async fn get_contacts(&self) -> Vec<PhotonContact> {
        self.repository
            .borrow_mut()
            .contacts()
            .ok()
            .unwrap_or_default()
    }

    pub(crate) async fn update_contact(&self, contact: PhotonContact) -> Result<()> {
        let contact_id = contact.id();
        let Some(origin) = self.get_contact(contact_id).await else {
            return Err(StateError::new(&format!(
                "Contact {} is not existing", contact_id)));
        };
        if origin.remark() == contact.remark()
            && origin.tags() == contact.tags()
            && origin.is_muted() == contact.is_muted()
            && origin.is_blocked() == contact.is_blocked()
        {
            return Err(StateError::new("No changes detected"));
        }
        if contact.revision() < origin.revision() {
            return Err(StateError::new(
                "Updated contact version is older than the current version",
            ));
        }

        let updated = origin.edit()
            .set_remark(contact.remark().map(ToString::to_string))
            .set_tags(contact.tags().map(ToString::to_string))
            .set_muted(contact.is_muted())
            .set_blocked(contact.is_blocked())
            .set_revision(origin.revision().saturating_add(1))
            .build();
        let mut updated = PhotonContact::from_contact(&updated);
        let mutation = ContactMutation::update(
            self.contacts_revision.get(),
            updated.to_opaque_document(&self.user_identity)?,
        );

        let revision = self.submit_contact_mutation(mutation).await?;

        updated.set_revision(revision.max(origin.revision().saturating_add(1)));
        if updated.is_blocked() {
            self.blocked_contacts.lock().unwrap().insert(*updated.id());
        } else {
            self.blocked_contacts.lock().unwrap().remove(updated.id());
        }
        if let Err(error) = self.put_contact(&updated).await {
            warn!("Failed to cache updated contact: {error}");
            self.contact_sync_needed.set(true);
        }
        Ok(())
    }

    pub(crate) async fn remove_contacts(&self, contact_ids: &[Id]) -> Result<()> {
        if contact_ids.is_empty() {
            return Err(ArgumentError::new("No contact IDs specified").into());
        }

        let mutation = ContactMutation::remove(
            self.contacts_revision.get(),
            contact_ids.to_vec(),
        );
        let revision = self.submit_contact_mutation(mutation).await?;

        self.remove_contacts_cache(revision, contact_ids);
        Ok(())
    }

    pub(crate) async fn clear_contacts(&self) -> Result<()> {
        let revision = self.contacts_revision.get();
        let mutation = ContactMutation::clear(revision);
        let confirmed = self.submit_contact_mutation(mutation).await?;

        self.clear_contacts_cache(confirmed);
        Ok(())
    }

    pub(crate) fn message(&self, recipient: Option<Id>) -> Box<dyn MessageBuilderHandler> {
        Box::new(SessionMessageBuilder {
            recipient,
            client: self.client_handle(),
            user_identity: self.user_identity.clone(),
            device_identity: self.device_identity.clone(),
            friend_sessions: self.session_contexts.clone(),
            blocked_contacts: self.blocked_contacts.clone(),
            origin_timestamp: self.origin_timestamp() as i64,
            conversation_contact: recipient.and_then(|id| {
                self.repository
                    .borrow_mut()
                    .contact(&id)
                    .ok()
                    .flatten()
                    .map(|contact| Box::new(contact) as Contact)
            }),
            conversations: self.repository.borrow().conversations_handle(),
            peer_id: *self.peer_id(),
            content_type: None,
            content_disposition: None,
            headers: Vec::new(),
            body: None,
            text: false,
        })
    }

}

/// Collects a message on this side, then publishes it.
///
/// The session itself stays on the verticle thread, so the builder captures the
/// pieces it needs (identities, the MQTT handle, the conversation cache) and
/// does all encoding and encryption on the caller's thread.
pub(crate) struct SessionMessageBuilder {
    recipient: Option<Id>,
    client: ClientHandle,
    user_identity: CryptoIdentity,
    device_identity: CryptoIdentity,
    friend_sessions: Arc<std::sync::Mutex<HashMap<Id, SessionContext>>>,
    blocked_contacts: Arc<std::sync::Mutex<HashSet<Id>>>,
    origin_timestamp: i64,
    conversation_contact: Option<Contact>,
    conversations: Arc<Mutex<HashMap<Id, PhotonConversation>>>,
    peer_id: Id,
    content_type: Option<String>,
    content_disposition: Option<ContentDisposition>,
    headers: Vec<(String, String)>,
    body: Option<Vec<u8>>,
    text: bool,
}

impl MessageBuilderHandler for SessionMessageBuilder {
    fn with_content_type(mut self: Box<Self>, content_type: &str) -> Box<dyn MessageBuilderHandler> {
        self.content_type = Some(content_type.to_string());
        self
    }

    fn with_content_disposition(mut self: Box<Self>, disposition: ContentDisposition) -> Box<dyn MessageBuilderHandler> {
        self.content_disposition = Some(disposition);
        self
    }

    fn with_text_body(mut self: Box<Self>, text: &str) -> Box<dyn MessageBuilderHandler> {
        self.body = Some(text.as_bytes().to_vec());
        self.text = true;
        self
    }

    fn with_binary_body(mut self: Box<Self>, data: Vec<u8>) -> Box<dyn MessageBuilderHandler> {
        self.body = Some(data);
        self.text = false;
        self
    }

    fn with_header(mut self: Box<Self>, key: &str, value: &str) -> Box<dyn MessageBuilderHandler> {
        self.headers.push((key.to_string(), value.to_string()));
        self
    }

    fn send(self: Box<Self>) -> Pin<Box<dyn Future<Output = Result<Message>> + Send>> {
        Box::pin(async move {
            let this = *self;
            let recipient = this
                .recipient
                .ok_or_else(|| ArgumentError::new("Message recipient is required"))?;
            if this.blocked_contacts.lock().unwrap().contains(&recipient) {
                return Err(StateError::new("Cannot send a message to a blocked contact").into());
            }
            let mqtt: mqtt::Client = this
                .client
                .lock()
                .unwrap()
                .clone()
                .ok_or_else(|| StateError::new("Messaging client is not running"))?;
            let body = this
                .body
                .ok_or_else(|| ArgumentError::new("Message content is required"))?;
            let headers = build_message_headers(
                this.headers,
                this.content_type,
                this.content_disposition,
                this.text,
            );

            let timestamp = this.origin_timestamp;
            let content = PhotonContent {
                headers: headers_to_cbor(&headers)?,
                format: if this.text {
                    ContentFormat::Text
                } else {
                    ContentFormat::Binary
                },
                body: if this.text {
                    Value::Text(
                        String::from_utf8(body)
                            .map_err(|_| EncodingError::new("Text message is not UTF-8"))?,
                    )
                } else {
                    Value::Bytes(body)
                },
            };
            let content_bytes = content.serialize();
            let (encrypted, session_context) = {
                let mut sessions = this.friend_sessions.lock().unwrap();
                let session = sessions
                    .get_mut(&recipient)
                    .ok_or_else(|| StateError::new(format!("No friend session for {recipient}")))?;
                (session.tx_crypto_context()?.encrypt_into(&content_bytes)?, session.clone())
            };
            let (mut wire, payload) = super::transport::seal_for(
                &this.user_identity,
                &this.device_identity,
                &this.peer_id,
                &recipient,
                MessageType::Content as i32,
                timestamp,
                encrypted,
                None,
                "content",
            )?;
            super::transport::publish_outbox(&mqtt, payload, "message").await?;

            // The returned message mirrors what a recipient would see, so the
            // caller can render it without a round trip.
            wire.set_from(*this.user_identity.id());
            wire.set_sent(boson_api::as_ms!(SystemTime::now()) as i64);
            wire.payload_bytes = content_bytes;
            wire.content = Some(content);
            wire.set_converstation_id(recipient);
            let contact = this
                .conversation_contact
                .unwrap_or_else(|| Box::new(PhotonContact::new(recipient, ContactType::Auto, timestamp)) as Contact);
            let boxed_message: Message = Box::new(wire);
            update_conversation(&this.conversations, contact, session_context, boxed_message.clone())?;
            Ok(boxed_message)
        })
    }
}

/// Folds the typed builder fields into the header map the wire format takes.
///
/// A non-text body defaults to `application/octet-stream`; an explicit content
/// type always wins, and so does an explicit content disposition.
fn build_message_headers(
    headers: Vec<(String, String)>,
    declared_type: Option<String>,
    disposition: Option<ContentDisposition>,
    text: bool,
) -> HashMap<String, serde_json::Value> {
    let mut merged: HashMap<String, serde_json::Value> = headers
        .into_iter()
        .map(|(key, value)| (key, serde_json::Value::String(value)))
        .collect();

    if let Some(declared_type) = declared_type {
        merged.insert(
            content_type::HEADER_NAME.into(),
            serde_json::Value::String(declared_type),
        );
    } else if !text && !merged.contains_key(content_type::HEADER_NAME) {
        merged.insert(
            content_type::HEADER_NAME.into(),
            serde_json::Value::String(content_type::ContentType::ApplicationOctetStream.as_str().into()),
        );
    }

    if let Some(disposition) = disposition {
        merged.insert(
            ContentDisposition::HEADER_NAME.into(),
            serde_json::Value::String(disposition.value()),
        );
    }
    merged
}

/// Converts JSON header values into their CBOR representation.
fn headers_to_cbor(headers: &HashMap<String, serde_json::Value>) -> Result<HashMap<String, Value>> {
    headers
        .iter()
        .map(|(key, value)| {
            serde_cbor::value::to_value(value)
                .map(|value| (key.clone(), value))
                .map_err(|error| {
                    EncodingError::new(format!("Encoding header failed: {error}")).into()
                })
        })
        .collect()
}

/// Folds a message into its conversation, creating the conversation on demand.
pub(super) fn update_conversation(
    conversations: &Arc<Mutex<HashMap<Id, PhotonConversation>>>,
    contact: Contact,
    session_context: SessionContext,
    message: Message,
) -> Result<()> {
    let mut conversations = conversations.lock().unwrap();
    let contact_id = *contact.id();
    let contact = PhotonContact::from_contact(&contact);
    let conversation = conversations
        .entry(contact_id)
        .or_insert_with(|| PhotonConversation::new(contact, session_context));
    conversation.update(message)
}

impl RpcServer {
    async fn send_message_internal(&self, mut message: PhotonMessage) -> Result<()> {
        use crate::MessageHandler;

        let payload = message.payload_as_bytes();
        let encrypted = if payload.is_empty() {
            Vec::new()
        } else {
            match message.message_type() {
                MessageType::Content => {
                    let conversation_id = message
                        .conversation_id()
                        .copied()
                        .unwrap_or_else(|| *message.recipient());
                    let mut sessions = self.session_contexts.lock().unwrap();
                    let session = sessions.get_mut(&conversation_id).ok_or_else(|| {
                        StateError::new(format!(
                            "No channel session context for {conversation_id}"
                        ))
                    })?;
                    session.tx_crypto_context()?.encrypt_into(payload)?
                }
                MessageType::Control => {
                    if message.recipient() == self.peer_id() {
                        payload.to_vec()
                    } else {
                        self.user_identity
                            .encrypt_into(message.recipient(), payload)
                            .map_err(|error| {
                                EncodingError::new(format!(
                                    "Encrypting message payload failed: {error}"
                                ))
                            })?
                    }
                }
                MessageType::State => {
                    return Err(StateError::new(
                        "INTERNAL ERROR: messaging client is not supposed to send state messages",
                    )
                    .into());
                }
                MessageType::Handshake => self
                    .user_identity
                    .encrypt_into(message.recipient(), payload)
                    .map_err(|error| {
                        EncodingError::new(format!(
                            "Encrypting message payload failed: {error}"
                        ))
                    })?,
            }
        };

        message.set_payload(encrypted);
        let encoded = message.serialize();
        let envelope = self
            .device_identity
            .encrypt_into(self.peer_id(), &encoded)
            .map_err(|error| {
                AuthenticationError::new(format!("Encrypting message failed: {error}"))
            })?;

        let mqtt: mqtt::Client = self
            .mqtt_client
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| StateError::new("Messaging client is not running"))?;
        super::transport::publish_outbox(&mqtt, envelope, "message").await
    }

    pub(super)async fn send_rpccall(
        &self,
        recipient: &Id,
        request: RPCRequest,
    ) -> Result<response::Value> {
        let timestamp = self.origin_timestamp();
        let method = request.method();
        let request = request.with_id(timestamp);
        let payload = request.serialize()?;
        let call = self
            .pending_calls
            .register(timestamp, method, *recipient)?;

        let message_id = PhotonMessage::message_id(self.device_identity.id(), timestamp)?;
        let message = PhotonMessage::outgoing(
            message_id,
            *recipient,
            MessageType::Control,
            timestamp,
            Value::Bytes(payload),
        );

        tokio::time::timeout(RPC_TIMEOUT, async {
            self.send_message_internal(message).await?;
            call.await
        })
        .await
        .map_err(|_| {
            warn!("RPC '{method:?}' timed out");
            RPCError::timeout()
        })?
    }
}
