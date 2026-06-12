"""
Roblox Group Ranking using Open Cloud API
No cookies needed - uses official API keys
"""
import os
import logging
import httpx
from typing import Optional, Dict, Any

logger = logging.getLogger(__name__)


class RobloxGroupRankerError(RuntimeError):
    """Base error for group ranking operations."""


class RoleNotFoundError(RobloxGroupRankerError):
    """Raised when a role display name cannot be resolved to an id."""


class RobloxGroupRanker:
    """Rank users in Roblox groups using the official Open Cloud API"""
    
    BASE_URL = "https://apis.roblox.com/cloud/v2"
    
    def __init__(self, api_key: str, group_id: int | str):
        """
        Initialize the ranker
        
        Args:
            api_key: Your Open Cloud API key with group:write permission
            group_id: Your Roblox group ID
        """
        self.api_key = api_key
        self.group_id = int(group_id)
        self.headers = {
            "x-api-key": api_key,
            "Content-Type": "application/json"
        }
        self._role_cache: Dict[str, int] = {}  # Cache role name -> role ID mapping
        self._role_id_to_rank_cache: Dict[int, int] = {}  # Cache role ID -> rank mapping
        self._role_id_to_path_cache: Dict[int, str] = {}  # Cache role ID -> full path mapping
        self._role_id_to_name_cache: Dict[int, str] = {}  # Cache role ID -> name for reverse lookup

    async def _get_user_membership(self, user_id: int) -> Optional[Dict[str, Any]]:
        """
        Get the membership payload for a user in the group.

        Args:
            user_id: Roblox user ID

        Returns:
            Membership payload dictionary or None if not found
        """
        url = f"{self.BASE_URL}/groups/{self.group_id}/memberships"
        filter_formats = [
            f"user == 'users/{user_id}'",
            f"user.path == 'users/{user_id}'",
        ]

        async with httpx.AsyncClient() as client:
            for filter_expr in filter_formats:
                params = {
                    "filter": filter_expr,
                    "maxPageSize": 1,
                }
                try:
                    response = await client.get(url, headers=self.headers, params=params)
                    response.raise_for_status()

                    data = response.json()
                    memberships = data.get("groupMemberships", [])
                    if memberships:
                        return memberships[0]
                except httpx.HTTPStatusError as e:
                    if e.response.status_code == 400:
                        continue
                    raise RobloxGroupRankerError(
                        f"Failed to get user membership: {e.response.status_code} - {e.response.text}"
                    ) from e
                except Exception as e:
                    raise RobloxGroupRankerError(f"Failed to get user membership: {e}") from e

        return None
    
    async def _get_user_membership_id(self, user_id: int) -> Optional[str]:
        """
        Get the membership ID for a user in the group
        
        Args:
            user_id: Roblox user ID
            
        Returns:
            Membership ID (e.g., "123456") or None if not found
        """
        membership = await self._get_user_membership(user_id)
        if not membership:
            logger.warning(f"User {user_id} not found in group {self.group_id}")
            return None

        path = str(membership.get("path", ""))
        if not path:
            logger.warning(f"Membership path missing for user {user_id} in group {self.group_id}: {membership}")
            return None

        membership_id = path.split("/")[-1]
        logger.info(f"Found membership ID {membership_id} for user {user_id}")
        return membership_id
    
    async def _refresh_role_cache(self) -> None:
        """Refresh the role cache with role names and IDs (with pagination support)"""
        url = f"{self.BASE_URL}/groups/{self.group_id}/roles"
        
        self._role_cache = {}
        self._role_id_to_rank_cache = {}
        self._role_id_to_path_cache = {}  # Cache role ID -> full path
        self._role_id_to_name_cache = {}  # Cache role ID -> name for reverse lookup
        
        async with httpx.AsyncClient() as client:
            try:
                cursor = None
                page_count = 0
                
                while True:
                    page_count += 1
                    params = {}
                    if cursor:
                        params["pageToken"] = cursor
                    params["maxPageSize"] = 100  # Request max page size
                    
                    logger.debug(f"Fetching roles page {page_count} (cursor: {cursor})")
                    response = await client.get(url, headers=self.headers, params=params)
                    response.raise_for_status()
                    
                    data = response.json()
                    roles = data.get("groupRoles", [])
                    
                    for role in roles:
                        # Extract role ID from path
                        path = role.get("path", "")
                        if not path:
                            continue
                            
                        role_id = int(path.split("/")[-1])
                        
                        # Get role name and rank - check multiple possible fields
                        role_name = role.get("name") or role.get("displayName") or role.get("roleName") or ""
                        rank = role.get("rank")
                        
                        # Log the raw role data for debugging
                        logger.debug(f"Role data: {role}")
                        
                        if role_name:
                            self._role_cache[role_name] = role_id
                            self._role_id_to_name_cache[role_id] = role_name
                        if rank is not None:
                            self._role_id_to_rank_cache[role_id] = rank
                        if path:
                            self._role_id_to_path_cache[role_id] = path
                    
                    # Check for next page
                    cursor = data.get("nextPageToken")
                    if not cursor:
                        break
                    
                    logger.debug(f"Found {len(roles)} roles on page {page_count}, continuing to next page...")
                
                # Log available roles for debugging
                available_role_ids = sorted(self._role_id_to_path_cache.keys())
                role_info_list = []
                for rid in available_role_ids:
                    name = self._role_id_to_name_cache.get(rid, "Unknown")
                    rank = self._role_id_to_rank_cache.get(rid, "?")
                    role_info_list.append(f"ID:{rid}='{name}' (rank:{rank})")
                
                # Sort by rank (highest first)
                role_info_list.sort(key=lambda x: int(x.split("(rank:")[1].split(")")[0]) if "rank:" in x and x.split("(rank:")[1].split(")")[0].isdigit() else -1, reverse=True)
                
                logger.info(f"Cached {len(self._role_cache)} role names from {len(available_role_ids)} total roles across {page_count} page(s)")
                logger.info(f"Available role IDs: {available_role_ids[:20]}{'...' if len(available_role_ids) > 20 else ''}")
                
                # Log all roles grouped by rank
                if role_info_list:
                    logger.info("All roles (sorted by rank):")
                    for role_info in role_info_list:
                        logger.info(f"  {role_info}")
                    
                    # Also show roles sorted by ID for reference
                    logger.debug("All roles (sorted by ID):")
                    role_info_list_by_id = sorted(role_info_list, key=lambda x: int(x.split("ID:")[1].split("=")[0]))
                    for role_info in role_info_list_by_id:
                        logger.debug(f"  {role_info}")
                
            except httpx.HTTPStatusError as e:
                logger.error(f"HTTP error getting roles: {e.response.status_code} - {e.response.text}")
                raise RobloxGroupRankerError(f"Failed to get roles: {e.response.status_code}") from e
            except Exception as e:
                logger.error(f"Error getting roles: {e}", exc_info=True)
                raise RobloxGroupRankerError(f"Failed to get roles: {str(e)}") from e
    
    async def _validate_role_id(self, role_id: int) -> str:
        """
        Validate that a role ID exists and return its full path
        
        Args:
            role_id: Role ID to validate
            
        Returns:
            Full role path (e.g., "groups/123/roles/456")
            
        Raises:
            RoleNotFoundError: If role ID doesn't exist
        """
        # Refresh cache if empty
        if not self._role_id_to_path_cache:
            await self._refresh_role_cache()
        
        # Check if role ID exists
        if role_id not in self._role_id_to_path_cache:
            # Refresh and try again
            await self._refresh_role_cache()
            if role_id not in self._role_id_to_path_cache:
                available_ids = sorted(self._role_id_to_path_cache.keys())
                available_with_ranks = [
                    f"ID:{rid} (rank:{self._role_id_to_rank_cache.get(rid, '?')})" 
                    for rid in available_ids
                ]
                raise RoleNotFoundError(
                    f"Role ID {role_id} not found in group {self.group_id}. "
                    f"Available role IDs: {available_ids}. "
                    f"Details: {', '.join(available_with_ranks)}"
                )
        
        role_path = self._role_id_to_path_cache[role_id]
        logger.debug(f"Validated role ID {role_id} -> path: {role_path}")
        return role_path
    
    async def get_role_id_by_rank(self, rank: int) -> int:
        """
        Get role ID by rank number
        
        Args:
            rank: Rank number (0-255)
            
        Returns:
            Role ID
            
        Raises:
            RoleNotFoundError: If role with that rank not found
        """
        # Refresh cache if empty
        if not self._role_id_to_rank_cache:
            await self._refresh_role_cache()
        
        # Find role ID with matching rank
        for role_id, role_rank in self._role_id_to_rank_cache.items():
            if role_rank == rank:
                role_name = self._role_id_to_name_cache.get(role_id, "Unknown")
                logger.info(f"Found rank {rank} -> Role ID: {role_id}, Name: '{role_name}'")
                return role_id
        
        # Refresh and try again
        await self._refresh_role_cache()
        for role_id, role_rank in self._role_id_to_rank_cache.items():
            if role_rank == rank:
                role_name = self._role_id_to_name_cache.get(role_id, "Unknown")
                logger.info(f"Found rank {rank} -> Role ID: {role_id}, Name: '{role_name}'")
                return role_id
        
        available_ranks = sorted(set(self._role_id_to_rank_cache.values()))
        raise RoleNotFoundError(
            f"Role with rank {rank} not found. Available ranks: {available_ranks}"
        )

    async def get_role_id_by_display_name(self, display_name: str) -> int:
        """
        Get role ID by display name
        
        Args:
            display_name: Role display name
            
        Returns:
            Role ID
            
        Raises:
            RoleNotFoundError: If role not found
        """
        if not display_name:
            raise ValueError("display_name must be a non-empty string")

        # Refresh cache if empty
        if not self._role_cache:
            await self._refresh_role_cache()
        
        # Log available roles for debugging
        logger.debug(f"Looking for role: '{display_name}' (available roles: {list(self._role_cache.keys())})")
        
        # Try to find role (case-insensitive)
        display_name_lower = display_name.lower().strip()
        for cached_name, role_id in self._role_cache.items():
            if cached_name.lower().strip() == display_name_lower:
                logger.info(f"Found role '{display_name}' -> role ID {role_id}")
                return role_id

        # Refresh cache and try again
        logger.debug("Role not found in cache, refreshing...")
        await self._refresh_role_cache()
        logger.debug(f"After refresh, available roles: {list(self._role_cache.keys())}")
        
        display_name_lower = display_name.lower().strip()
        for cached_name, role_id in self._role_cache.items():
            if cached_name.lower().strip() == display_name_lower:
                logger.info(f"Found role '{display_name}' -> role ID {role_id} (after refresh)")
                return role_id
        
        # Provide helpful error message with available roles
        available = ", ".join(sorted(self._role_cache.keys())) if self._role_cache else "none"
        raise RoleNotFoundError(
            f"Role not found: '{display_name}'. Available roles: {available}"
        )
    
    async def _get_role_id_from_role_id_or_name(self, role_id: Optional[int], role_name: Optional[str]) -> int:
        """Helper to get role ID from either role_id or role_name"""
        if role_id is not None:
            return role_id
        elif role_name is not None:
            return await self.get_role_id_by_display_name(role_name)
        else:
            raise ValueError("Either role_id or role_name must be provided")

    async def rank_user_to_role_id(self, user_id: int | str, role_id: int | str) -> Dict[str, Any]:
        """
        Rank a user to a specific role ID
        
        Args:
            user_id: Roblox user ID
            role_id: Role ID to assign
            
        Returns:
            Result dictionary
        """
        user_id = int(user_id)
        role_id = int(role_id)
        
        logger.info(f"Ranking user {user_id} to role {role_id} in group {self.group_id}")
        
        # Step 1: Validate role ID exists and get its full path
        role_path = await self._validate_role_id(role_id)
        logger.debug(f"Validated role ID {role_id} -> path: {role_path}")
        
        # Step 2: Get user's membership ID
        membership_id = await self._get_user_membership_id(user_id)
        if not membership_id:
            raise RobloxGroupRankerError(
                f"User {user_id} is not a member of group {self.group_id}. "
                "The user must be in the group before they can be ranked."
            )
        
        # Step 3: Update membership with new role
        # Use the full role path from the API response
        url = f"{self.BASE_URL}/groups/{self.group_id}/memberships/{membership_id}"
        payload = {
            "role": role_path  # Use the full path from the roles endpoint
        }
        
        logger.debug(f"PATCH {url} with payload: {payload}")
        
        async with httpx.AsyncClient() as client:
            try:
                response = await client.patch(
                    url, 
                    headers=self.headers, 
                    json=payload
                )
                response.raise_for_status()
                
                result_data = response.json() if response.content else {}
                logger.info(f"Successfully ranked user {user_id} to role {role_id}")
                return {"success": True, "userId": user_id, "roleId": role_id, "data": result_data}
                
            except httpx.HTTPStatusError as e:
                error_msg = f"HTTP error ranking user: {e.response.status_code}"
                if e.response.text:
                    error_msg += f" - {e.response.text}"
                    logger.error(f"Full error response: {error_msg}")
                else:
                    logger.error(f"HTTP {e.response.status_code} with no response body")
                raise RobloxGroupRankerError(error_msg) from e
            except Exception as e:
                logger.error(f"Error ranking user: {e}", exc_info=True)
                raise RobloxGroupRankerError(f"Failed to rank user: {str(e)}") from e

    async def rank_user_to_role_name(self, user_id: int | str, role_display_name: str) -> Dict[str, Any]:
        """
        Rank a user to a specific role by display name
        
        Args:
            user_id: Roblox user ID
            role_display_name: Role display name
            
        Returns:
            Result dictionary
        """
        role_id = await self.get_role_id_by_display_name(role_display_name)
        return await self.rank_user_to_role_id(user_id, role_id)
    
    async def aclose(self) -> None:
        """Close any resources (for compatibility with old interface)"""
        # Open Cloud API doesn't require persistent connections
        pass
    
    # Additional helper methods from the new implementation
    async def get_user_current_rank(self, user_id: int) -> Optional[int]:
        """
        Get a user's current rank in the group
        
        Args:
            user_id: Roblox user ID
            
        Returns:
            Current rank number or None if not found
        """
        membership = await self._get_user_membership(user_id)
        if not membership:
            return None

        try:
            role_value = membership.get("role")
            role_path = ""

            if isinstance(role_value, str):
                role_path = role_value
            elif isinstance(role_value, dict):
                role_path = str(role_value.get("path") or role_value.get("name") or "")

            if not role_path:
                role_path = str(membership.get("rolePath") or "")

            if not role_path:
                logger.error("Membership payload missing role path: %s", membership)
                raise RobloxGroupRankerError("Membership payload missing role path")

            role_id = int(role_path.split("/")[-1])

            if not self._role_id_to_rank_cache:
                await self._refresh_role_cache()

            cached_rank = self._role_id_to_rank_cache.get(role_id)
            if isinstance(cached_rank, int):
                return cached_rank

            await self._refresh_role_cache()
            refreshed_rank = self._role_id_to_rank_cache.get(role_id)
            if isinstance(refreshed_rank, int):
                return refreshed_rank

            logger.error(
                "Unable to resolve rank from role cache for user_id=%s role_id=%s membership=%s",
                user_id,
                role_id,
                membership,
            )
            raise RobloxGroupRankerError(
                f"Could not resolve rank for role_id={role_id} in group {self.group_id}"
            )
        except Exception as e:
            logger.error(f"Error getting user rank: {e}", exc_info=True)
            if isinstance(e, RobloxGroupRankerError):
                raise
            raise RobloxGroupRankerError(f"Failed to get current rank: {e}") from e


def group_ranker_from_env(
    *,
    api_key_env: tuple[str, ...] = ("ROBLOX_GROUP_API_KEY", "GROUP_RANKER_API_KEY", "GROUP_API_KEY", "ROBLOX_OPEN_CLOUD_KEY"),
    group_id_env: str = "ROBLOX_GROUP_ID",
) -> RobloxGroupRanker:
    """
    Instantiate a RobloxGroupRanker using environment variables.

    Tries the provided env var names (in order) for the API key and expects
    ``group_id_env`` to contain the numeric Roblox group id.
    
    Uses Open Cloud API - no cookies or authentication tokens needed!
    """
    api_key: Optional[str] = None
    chosen_api_key_env_name: Optional[str] = None
    for name in api_key_env:
        value = os.getenv(name)
        if value:
            normalized_value = value.strip()
            if normalized_value:
                api_key = normalized_value
                chosen_api_key_env_name = name
                break
    if not api_key:
        fallback_api_key = os.getenv("ROBLOX_API_KEY")
        if fallback_api_key and fallback_api_key.strip():
            api_key = fallback_api_key.strip()
            chosen_api_key_env_name = "ROBLOX_API_KEY"
    if not api_key:
        raise RuntimeError(
            f"Roblox group API key not configured. Set one of: {', '.join(api_key_env)}"
        )

    group_id_value = os.getenv(group_id_env)
    if not group_id_value:
        raise RuntimeError(f"Roblox group id not configured. Set {group_id_env}.")
    group_id_value = group_id_value.strip()
    if not group_id_value:
        raise RuntimeError(f"Roblox group id not configured. Set {group_id_env}.")

    logger.info(
        "Using Open Cloud API for group ranking (env=%s, key_length=%s)",
        chosen_api_key_env_name,
        len(api_key),
    )

    return RobloxGroupRanker(api_key=api_key, group_id=int(group_id_value))
