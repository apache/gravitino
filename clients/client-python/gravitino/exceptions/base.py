# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.


class GravitinoRuntimeException(RuntimeError):
    """Base class for all Gravitino runtime exceptions."""

    def __init__(self, message, *args):
        super().__init__(message % args if args else message)


class RESTException(RuntimeError):
    """An exception thrown when a REST request fails."""

    def __init__(self, message, *args):
        super().__init__(message % args if args else message)


class HTTPResponseException(RESTException):
    """An HTTP failure whose response cannot be used as a domain error.

    Attributes:
        status_code: The HTTP status received from the server.
        request_method: The original client request's HTTP method.
        endpoint: The request origin, without credentials, path or query parameters.
    """

    def __init__(
        self, status_code: int, request_method: str, endpoint: str, reason: str
    ):
        """Create an error from safe context and a fixed diagnostic reason."""
        self.status_code = status_code
        self.request_method = request_method
        self.endpoint = endpoint
        self._reason = reason
        super().__init__(
            "HTTP %s for %s %s: %s", status_code, request_method, endpoint, reason
        )

    def __reduce__(self):
        """Reconstruct the exception with its safe context and instance state."""
        return (
            type(self),
            (self.status_code, self.request_method, self.endpoint, self._reason),
            self.__dict__,
        )


class IllegalArgumentException(ValueError):
    """Base class for all exceptions thrown when arguments are invalid."""

    def __init__(self, message, *args):
        super().__init__(message % args if args else message)


class IllegalNameIdentifierException(IllegalArgumentException):
    """An exception thrown when a name identifier is invalid."""


class IllegalNamespaceException(IllegalArgumentException):
    """An exception thrown when a namespace is invalid."""


class InternalError(GravitinoRuntimeException):
    """Base class for all exceptions thrown internally"""


class NotFoundException(GravitinoRuntimeException):
    """Base class for all exceptions thrown when a resource is not found."""


class NoSuchSchemaException(NotFoundException):
    """An exception thrown when a schema is not found."""


class NoSuchFilesetException(NotFoundException):
    """Exception thrown when a file with specified name is not existed."""


class NoSuchLocationNameException(NotFoundException):
    """Exception thrown when a fileset location name is not found."""


class NoSuchCredentialException(NotFoundException):
    """Exception thrown when a credential with specified credential type is not existed."""


class NoSuchMetalakeException(NotFoundException):
    """An exception thrown when a metalake is not found."""


class NoSuchCatalogException(NotFoundException):
    """An exception thrown when a catalog is not found."""


class NoSuchModelException(NotFoundException):
    """An exception thrown when a model is not found."""


class NoSuchModelVersionException(NotFoundException):
    """An exception thrown when a model version is not found."""


class NoSuchModelVersionURINameException(NotFoundException):
    """An exception thrown when a URI name of a model version is not found."""


class AlreadyExistsException(GravitinoRuntimeException):
    """Base exception thrown when an entity or resource already exists."""


class MetalakeAlreadyExistsException(AlreadyExistsException):
    """An exception thrown when a metalake already exists."""


class SchemaAlreadyExistsException(AlreadyExistsException):
    """An exception thrown when a schema already exists."""


class CatalogAlreadyExistsException(AlreadyExistsException):
    """An exception thrown when a resource already exists."""


class ModelAlreadyExistsException(AlreadyExistsException):
    """An exception thrown when a model already exists."""


class ModelVersionAliasesAlreadyExistException(AlreadyExistsException):
    """An exception thrown when model version with aliases already exists."""


class NotEmptyException(GravitinoRuntimeException):
    """Base class for all exceptions thrown when a resource is not empty."""


class NonEmptySchemaException(NotEmptyException):
    """Exception thrown when a namespace is not empty."""


class InUseException(GravitinoRuntimeException):
    """Base class for all exceptions thrown when an entity is in use and cannot be deleted."""


class MetalakeInUseException(InUseException):
    """An exception thrown when a metalake is in use and cannot be deleted."""


class CatalogInUseException(InUseException):
    """An Exception thrown when a catalog is in use and cannot be deleted."""


class NotInUseException(GravitinoRuntimeException):
    """Base class for all exceptions thrown when an entity is not in use."""


class MetalakeNotInUseException(NotInUseException):
    """An exception thrown when operating on not in use metalake."""


class CatalogNotInUseException(NotInUseException):
    """An exception thrown when operating on not in use catalog."""


class UnsupportedOperationException(GravitinoRuntimeException):
    """Base class for all exceptions thrown when an operation is unsupported"""


class UnknownError(RuntimeError):
    """An exception thrown when other unknown exception is thrown"""


class ConnectionFailedException(GravitinoRuntimeException):
    """An exception thrown when connect to catalog failed."""


class ServiceUnavailableException(GravitinoRuntimeException):
    """An exception thrown when a configured dependency is temporarily unavailable."""


class OptimisticLockException(GravitinoRuntimeException):
    """Raised when another update changes an entity before a write completes."""


class UnauthorizedException(GravitinoRuntimeException):
    """An exception thrown when a user is not authorized to perform an action."""


class BadRequestException(GravitinoRuntimeException):
    """An exception thrown when the request is invalid."""


class IllegalStateException(GravitinoRuntimeException):
    """An exception thrown when the state is invalid."""


class NoSuchTagException(NotFoundException):
    """An exception thrown when a tag with specified name is not existed."""


class TagAlreadyExistsException(AlreadyExistsException):
    """An exception thrown when a tag with specified name already exists."""


class TagAlreadyAssociatedException(AlreadyExistsException):
    """Exception thrown when a tag with specified name already associated to a metadata object."""


class NoSuchPolicyException(NotFoundException):
    """An exception thrown when a policy with specified name is not existed."""


class PolicyAlreadyExistsException(AlreadyExistsException):
    """An exception thrown when a policy with specified name already exists."""


class PolicyAlreadyAssociatedException(AlreadyExistsException):
    """Exception thrown when a policy with specified name already associated to a tag."""


class JobTemplateAlreadyExistsException(AlreadyExistsException):
    """An exception thrown when a job template with specified name already exists."""


class IllegalJobTemplateOperationException(IllegalArgumentException):
    """An exception thrown when an illegal operation is attempted on a job template.

    This exception is raised when attempting to modify or delete a built-in job template,
    or when trying to create a user template with a reserved name (e.g., starting with 'builtin-').
    """


class NoSuchJobTemplateException(NotFoundException):
    """An exception thrown when a job template with specified name is not found."""


class NoSuchJobException(NotFoundException):
    """An exception thrown when a job with specified name is not found."""


class ForbiddenException(GravitinoRuntimeException):
    """An exception thrown when a user is forbidden to perform an action."""


class IllegalStatisticNameException(IllegalArgumentException):
    """An exception thrown when a statistic has an illegal name."""


class UnmodifiableStatisticException(UnsupportedOperationException):
    """An exception thrown when attempting to modify an unmodifiable statistic."""


class NoSuchTableException(NotFoundException):
    """An exception thrown when a table with specified name is not existed."""


class NoSuchViewException(NotFoundException):
    """An exception thrown when a view with specified name is not found."""


class NoSuchPartitionException(NotFoundException):
    """An exception thrown when a partition with specified name is not existed."""


class PartitionAlreadyExistsException(AlreadyExistsException):
    """An exception thrown when a partition with specified name already exists."""


class TableAlreadyExistsException(AlreadyExistsException):
    """An exception thrown when a table already exists."""


class ViewAlreadyExistsException(AlreadyExistsException):
    """An exception thrown when a view already exists."""


class NoSuchFunctionException(NotFoundException):
    """An exception thrown when a function with specified name is not found."""


class FunctionAlreadyExistsException(AlreadyExistsException):
    """An exception thrown when a function already exists."""


class NoSuchSemanticModelException(NotFoundException):
    """An exception thrown when a Semantic Model with specified name is not found."""


class NoSuchSemanticModelRevisionException(NotFoundException):
    """The requested Semantic Model revision could not be found."""


class SemanticModelAlreadyExistsException(AlreadyExistsException):
    """An exception thrown when a Semantic Model already exists."""


class IllegalSemanticModelException(IllegalArgumentException):
    """An exception thrown when a Semantic Model definition is invalid."""


class IllegalPrivilegeException(IllegalArgumentException):
    """An exception thrown when a privilege is invalid."""


class IllegalMetadataObjectException(IllegalArgumentException):
    """An exception thrown when a metadata object is invalid."""


class IllegalRoleException(IllegalArgumentException):
    """An exception thrown when a role is invalid."""


class NoSuchRoleException(NotFoundException):
    """Exception thrown when a role with specified name is not existed."""


class NoSuchMetadataObjectException(NotFoundException):
    """Exception thrown when a metadata object with specified name doesn't exist."""


class RoleAlreadyExistsException(AlreadyExistsException):
    """Exception thrown when a role with specified name already exists."""


class NoSuchUserException(NotFoundException):
    """An exception thrown when a user is not found."""


class UserAlreadyExistsException(AlreadyExistsException):
    """An exception thrown when a user already exists."""


class NoSuchGroupException(NotFoundException):
    """An exception thrown when a group is not found."""


class GroupAlreadyExistsException(AlreadyExistsException):
    """An exception thrown when a group already exists."""


class NoSuchDomainException(NotFoundException):
    """The domain does not exist or is not visible to the caller."""


class DomainAlreadyExistsException(AlreadyExistsException):
    """A domain with the requested name already exists."""


class BackingTagAlreadyBoundException(AlreadyExistsException):
    """The backing tag conflicts with another domain's binding."""


class NonEmptyDomainException(NotEmptyException):
    """A domain with subdomains, glossary terms, or Knowledge Base Articles cannot be deleted."""


class IllegalOntologyException(IllegalArgumentException):
    """An ontology document or definition is invalid."""


class IllegalOntologyMappingException(IllegalArgumentException):
    """An ontology mapping document or reference is invalid."""


class NoSuchOntologyException(NotFoundException):
    """The ontology does not exist."""


class NoSuchOntologyMappingException(NotFoundException):
    """The ontology mapping does not exist."""


class OntologyAlreadyExistsException(AlreadyExistsException):
    """An ontology with the same name already exists."""


class OntologyMappingAlreadyExistsException(AlreadyExistsException):
    """A mapping with the same name already exists under the model."""


class OntologyInUseException(InUseException):
    """Live mappings prevent the ontology change."""


class NoSuchKnowledgeBaseArticleException(NotFoundException):
    """The article does not exist or is not visible to the caller."""


class KnowledgeBaseArticleAlreadyExistsException(AlreadyExistsException):
    """An article with the requested name already exists."""


class ArticleRevisionConflictException(OptimisticLockException):
    """The supplied article revision no longer matches the current revision."""


class NoSuchTermException(NotFoundException):
    """The glossary term does not exist or is not visible to the caller."""


class UnapprovedTermException(GravitinoRuntimeException):
    """An article cannot acquire a binding to an unapproved glossary term."""


class TermAlreadyExistsException(AlreadyExistsException):
    """A glossary term with the requested name already exists."""


class TermVersionConflictException(OptimisticLockException):
    """The supplied term revision no longer matches the current revision."""


class LookupTooBroadException(IllegalArgumentException):
    """A glossary lookup cannot complete within its work budget."""
