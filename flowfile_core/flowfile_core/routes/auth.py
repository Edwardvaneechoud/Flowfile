# app_routes/auth.py

import os

from fastapi import APIRouter, Depends, Form, HTTPException, Request, status
from sqlalchemy.orm import Session

from flowfile_core.assistant import retention as assistant_retention
from flowfile_core.auth import sharing
from flowfile_core.auth.jwt import (
    create_access_token,
    create_refresh_token,
    decode_refresh_token,
    get_current_active_user,
    get_current_admin_user,
    invalidate_user_cache,
)
from flowfile_core.auth.models import ChangePassword, Token, User, UserCreate, UserUpdate
from flowfile_core.auth.password import PASSWORD_REQUIREMENTS, get_password_hash, validate_password, verify_password
from flowfile_core.database import models as db_models
from flowfile_core.database.connection import get_db
from flowfile_core.delta_sharing.queries import delete_shares
from flowfile_core.fileExplorer import workspace
from flowfile_core.hub_client import session as hub_session
from shared import server_extension

router = APIRouter()


@router.post("/token", response_model=Token)
def login_for_access_token(
    request: Request,
    db: Session = Depends(get_db),
    username: str | None = Form(None),
    password: str | None = Form(None),
):
    # In Electron mode, auto-authenticate without requiring form data
    if os.environ.get("FLOWFILE_MODE") == "electron":
        access_token = create_access_token(data={"sub": "local_user"})
        return {"access_token": access_token, "token_type": "bearer"}
    else:
        # In Docker mode, authenticate against database
        _refuse_passwords()
        if not username or not password:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Incorrect username or password",
                headers={"WWW-Authenticate": "Bearer"},
            )

        user = db.query(db_models.User).filter(db_models.User.username == username).first()

        if not user or not verify_password(password, user.hashed_password):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Incorrect username or password",
                headers={"WWW-Authenticate": "Bearer"},
            )

        access_token = create_access_token(data={"sub": user.username})
        refresh_token = create_refresh_token(data={"sub": user.username})
        return {"access_token": access_token, "refresh_token": refresh_token, "token_type": "bearer"}


def _refuse_passwords() -> None:
    """403 on a server whose extension signs people in elsewhere: neither a password nor a session that began with one
    is taken there.
    """
    refusal = server_extension.call("password_refusal")
    if refusal is not None:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=refusal)


@router.post("/refresh", response_model=Token)
def refresh_access_token(
    refresh_token: str = Form(...),
    db: Session = Depends(get_db),
):
    """Exchange a valid refresh token for a new access token and refresh token.

    An account that signs in elsewhere is renewed by the server's extension (``refresh_session``, given the sign-in
    ``sid`` the token names), which answers the new pair or refuses. On a server that takes no passwords the session
    of any other account is not renewed: 403, as its password sign-in is.
    """
    claims = decode_refresh_token(refresh_token)
    username, sid = claims["sub"], claims.get("sid")

    user = db.query(db_models.User).filter(db_models.User.username == username).first()
    if user is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="User no longer exists",
            headers={"WWW-Authenticate": "Bearer"},
        )
    if user.disabled:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="User account is disabled",
            headers={"WWW-Authenticate": "Bearer"},
        )

    renewed = server_extension.call("refresh_session", db, user, sid)
    if renewed is not None:
        return renewed
    _refuse_passwords()
    new_access_token = create_access_token(data={"sub": user.username})
    new_refresh_token = create_refresh_token(data={"sub": user.username})
    return {
        "access_token": new_access_token,
        "refresh_token": new_refresh_token,
        "token_type": "bearer",
        "expires_at": None,
    }


@router.post("/logout", status_code=status.HTTP_204_NO_CONTENT)
def logout(current_user: User = Depends(get_current_active_user)) -> None:
    """Sign out: a sign-in made elsewhere is ended there by the server's extension as far as that answers, and
    forgotten here. Answers 204 either way; a plain server keeps no session, so there is nothing to end.
    """
    server_extension.call("sign_out", current_user.id)
    return None


@router.get("/sign_in_method")
def sign_in_method() -> dict:
    """How people sign in on this server: ``{"method": "password"}``, or what its extension answers, with the ``url``
    where a person's browser starts the sign-in.
    """
    return server_extension.call("sign_in_method", default={"method": "password"})


@router.get("/users/me", response_model=User)
async def read_users_me(current_user=Depends(get_current_active_user)):
    return current_user


# ============= Admin User Management Endpoints =============


@router.get("/users", response_model=list[User])
def list_users(current_user: User = Depends(get_current_admin_user), db: Session = Depends(get_db)):
    """List all users (admin only)"""
    users = db.query(db_models.User).all()
    return [
        User(
            username=u.username,
            id=u.id,
            email=u.email,
            full_name=u.full_name,
            disabled=u.disabled,
            is_admin=u.is_admin,
            must_change_password=u.must_change_password,
        )
        for u in users
    ]


@router.post("/users", response_model=User)
def create_user(
    user_data: UserCreate, current_user: User = Depends(get_current_admin_user), db: Session = Depends(get_db)
):
    """Create a new user (admin only)"""
    if user_data.username == sharing.INTERNAL_SERVICE_USERNAME:
        # Reserved sentinel: sharing classifies principals as the synthetic kernel
        # identity by this username, so a real user named this way would be locked
        # out of their own resources.
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Username is reserved")
    existing_user = db.query(db_models.User).filter(db_models.User.username == user_data.username).first()
    if existing_user:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Username already exists")

    if user_data.email:
        existing_email = db.query(db_models.User).filter(db_models.User.email == user_data.email).first()
        if existing_email:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Email already exists")

    is_valid, error_message = validate_password(user_data.password)
    if not is_valid:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=error_message)

    hashed_password = get_password_hash(user_data.password)
    new_user = db_models.User(
        username=user_data.username,
        email=user_data.email or f"{user_data.username}@flowfile.app",
        full_name=user_data.full_name,
        hashed_password=hashed_password,
        is_admin=user_data.is_admin,
        must_change_password=True,
    )
    db.add(new_user)
    db.commit()
    db.refresh(new_user)

    return User(
        username=new_user.username,
        id=new_user.id,
        email=new_user.email,
        full_name=new_user.full_name,
        disabled=new_user.disabled,
        is_admin=new_user.is_admin,
        must_change_password=new_user.must_change_password,
    )


def _recheck_kernel_tables() -> None:
    """Take out of the kernels' folders the catalog tables of a person disabled or deleted, whose kernels keep none
    (``kernel_tables.recheck``, which logs a failure and never raises)."""
    from flowfile_core.catalog.services import kernel_tables

    kernel_tables.recheck()


@router.put("/users/{user_id}", response_model=User)
def update_user(
    user_id: int,
    user_data: UserUpdate,
    current_user: User = Depends(get_current_admin_user),
    db: Session = Depends(get_db),
):
    """Update a user (admin only)"""
    user = db.query(db_models.User).filter(db_models.User.id == user_id).first()
    if not user:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="User not found")
    # Auth cache is keyed by the pre-edit username.
    username_before_update = user.username

    # Prevent admin from disabling themselves
    if user.id == current_user.id and user_data.disabled:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Cannot disable your own account")

    # Prevent admin from removing their own admin status
    if user.id == current_user.id and user_data.is_admin is False:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Cannot remove your own admin privileges")

    if user_data.email is not None:
        existing_email = (
            db.query(db_models.User)
            .filter(db_models.User.email == user_data.email, db_models.User.id != user_id)
            .first()
        )
        if existing_email:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Email already exists")
        user.email = user_data.email

    if user_data.full_name is not None:
        user.full_name = user_data.full_name

    if user_data.disabled is not None:
        user.disabled = user_data.disabled

    if user_data.is_admin is not None:
        user.is_admin = user_data.is_admin

    if user_data.password is not None:
        is_valid, error_message = validate_password(user_data.password)
        if not is_valid:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=error_message)
        user.hashed_password = get_password_hash(user_data.password)
        user.must_change_password = True

    if user_data.must_change_password is not None:
        user.must_change_password = user_data.must_change_password

    db.commit()
    db.refresh(user)
    invalidate_user_cache(username_before_update)
    if user_data.disabled:
        _recheck_kernel_tables()

    return User(
        username=user.username,
        id=user.id,
        email=user.email,
        full_name=user.full_name,
        disabled=user.disabled,
        is_admin=user.is_admin,
        must_change_password=user.must_change_password,
    )


@router.delete("/users/{user_id}")
def delete_user(user_id: int, current_user: User = Depends(get_current_admin_user), db: Session = Depends(get_db)):
    """Delete a user (admin only)"""
    user = db.query(db_models.User).filter(db_models.User.id == user_id).first()
    if not user:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="User not found")

    # Prevent admin from deleting themselves
    if user.id == current_user.id:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Cannot delete your own account")

    # Personal credential rows — everything keyed by user_id in the sharing
    # registry: secrets + all connection types — die with the user, including any
    # sharing grants on them: SQLite reuses rowids, so a stale grant would attach
    # to a future resource created with the same id. Catalog content
    # (owner_id/created_by keyed) is deliberately retained, so its grants stay
    # meaningful. Groups the user ran persist; global admins can administer them.
    for resource_type, spec in sharing.RESOURCE_REGISTRY.items():
        if spec.owner_attr != "user_id":
            continue
        resource_ids = [row[0] for row in db.query(spec.model.id).filter(spec.model.user_id == user_id)]
        if not resource_ids:
            continue
        db.query(db_models.ResourceGrant).filter(
            db_models.ResourceGrant.resource_type == resource_type,
            db_models.ResourceGrant.resource_id.in_(resource_ids),
        ).delete(synchronize_session=False)
        if spec.model is db_models.Secret:
            # A catalog kept elsewhere signed in with one keeps its row; it is entered again, never another's id.
            db.query(db_models.ExternalCatalog).filter(db_models.ExternalCatalog.secret_id.in_(resource_ids)).update(
                {db_models.ExternalCatalog.secret_id: None}, synchronize_session=False
            )
        db.query(spec.model).filter(spec.model.id.in_(resource_ids)).delete(synchronize_session=False)
    sharing.delete_memberships_for_user(db, user_id)

    # workspace_projects is not share-registered, so plain row deletion suffices.
    # Removing these prevents a future user receiving the same rowid from inheriting
    # an orphan is_active=True project (rowid reuse; SQLite FK enforcement is off).
    db.query(db_models.WorkspaceProject).filter(db_models.WorkspaceProject.owner_id == user_id).delete(
        synchronize_session=False
    )
    # A hub person's mapping and hub session go too: a reused rowid would otherwise hand both to the next account.
    server_extension.call("account_removed", db, user_id)
    hub_session.clear(user_id)

    # Notification channels hold an encrypted webhook credential and rules keep alerting
    # after the owner is gone — a reused user rowid would inherit both. History rows go
    # with the channels (that is also how history ownership is resolved).
    channel_ids = [
        row[0]
        for row in db.query(db_models.NotificationChannel.id).filter(
            db_models.NotificationChannel.owner_id == user_id
        )
    ]
    if channel_ids:
        db.query(db_models.NotificationOutbox).filter(
            db_models.NotificationOutbox.channel_id.in_(channel_ids)
        ).delete(synchronize_session=False)
    db.query(db_models.NotificationRule).filter(db_models.NotificationRule.owner_id == user_id).delete(
        synchronize_session=False
    )
    db.query(db_models.NotificationChannel).filter(db_models.NotificationChannel.owner_id == user_id).delete(
        synchronize_session=False
    )

    # Published APIs run as their owner: their endpoints, consumers, grants and keys go with them.
    endpoint_ids = db.query(db_models.FlowApiEndpoint.id).filter_by(owner_id=user_id)
    consumer_ids = db.query(db_models.ApiConsumer.id).filter_by(owner_id=user_id)
    db.query(db_models.ApiConsumerEndpoint).filter(
        db_models.ApiConsumerEndpoint.endpoint_id.in_(endpoint_ids)
        | db_models.ApiConsumerEndpoint.consumer_id.in_(consumer_ids)
    ).delete(synchronize_session=False)
    # Delta shares are served as their owner: the shares, their tables and every grant on them go too.
    db.query(db_models.ApiConsumerDeltaShare).filter(
        db_models.ApiConsumerDeltaShare.consumer_id.in_(consumer_ids)
    ).delete(synchronize_session=False)
    delete_shares(db, db.query(db_models.DeltaShare.id).filter_by(owner_id=user_id))
    db.query(db_models.FlowApiKey).filter(
        (db_models.FlowApiKey.owner_id == user_id)
        | db_models.FlowApiKey.endpoint_id.in_(endpoint_ids)
        | db_models.FlowApiKey.consumer_id.in_(consumer_ids)
    ).delete(synchronize_session=False)
    db.query(db_models.ApiConsumer).filter_by(owner_id=user_id).delete(synchronize_session=False)
    db.query(db_models.FlowApiEndpoint).filter_by(owner_id=user_id).delete(synchronize_session=False)
    # Schedules go with their trigger tables and rules, so an account that later gets this id inherits none.
    schedule_ids = db.query(db_models.FlowSchedule.id).filter_by(owner_id=user_id)
    # Their runs stay as the flow's history, no longer pointing at a schedule.
    db.query(db_models.FlowRun).filter(db_models.FlowRun.schedule_id.in_(schedule_ids)).update(
        {db_models.FlowRun.schedule_id: None}, synchronize_session=False
    )
    db.query(db_models.ScheduleTriggerTable).filter(
        db_models.ScheduleTriggerTable.schedule_id.in_(schedule_ids)
    ).delete(synchronize_session=False)
    db.query(db_models.NotificationRule).filter(db_models.NotificationRule.schedule_id.in_(schedule_ids)).delete(
        synchronize_session=False
    )
    db.query(db_models.FlowSchedule).filter_by(owner_id=user_id).delete(synchronize_session=False)
    assistant_retention.delete_for_user(db, user_id)

    db.delete(user)
    try:
        # A later account given the same id starts with an empty workspace.
        with workspace.retiring(user_id):
            db.commit()
    except OSError as failed:
        db.rollback()
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"The account's workspace could not be set aside, so the account is kept: {failed}",
        ) from failed
    invalidate_user_cache(user.username)
    _recheck_kernel_tables()

    return {"message": f"User '{user.username}' deleted successfully"}


# ============= User Self-Service Endpoints =============


@router.post("/users/me/change-password", response_model=User)
def change_own_password(
    password_data: ChangePassword, current_user: User = Depends(get_current_active_user), db: Session = Depends(get_db)
):
    """Change the current user's password"""
    user = db.query(db_models.User).filter(db_models.User.id == current_user.id).first()
    if not user:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="User not found")

    if not verify_password(password_data.current_password, user.hashed_password):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Current password is incorrect")

    is_valid, error_message = validate_password(password_data.new_password)
    if not is_valid:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=error_message)

    user.hashed_password = get_password_hash(password_data.new_password)
    user.must_change_password = False
    db.commit()
    db.refresh(user)
    invalidate_user_cache(user.username)

    return User(
        username=user.username,
        id=user.id,
        email=user.email,
        full_name=user.full_name,
        disabled=user.disabled,
        is_admin=user.is_admin,
        must_change_password=user.must_change_password,
    )


@router.get("/password-requirements")
async def get_password_requirements():
    """Get password requirements for client-side validation"""
    return PASSWORD_REQUIREMENTS
