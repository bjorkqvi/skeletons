from __future__ import annotations
from typing import TYPE_CHECKING
import numpy as np
import xarray as xr
from .managers.dataset_manager import DatasetManager
from .managers.dask_manager import DaskManager
from .managers.quicklook_manager import QuickLookManager
from .managers.reshape_manager import ReshapeManager
from .managers.resample_manager import ResampleManager, create_new_class
if TYPE_CHECKING:
    from .managers.coordinate_manager import CoordinateManager

from . import logger
from .decoders import (
    identify_core_in_ds,
    set_core_vars_to_skeleton_from_ds,
    create_new_class_dynamically,
    remap_coords_of_ds_vars_to_skeleton_names,
    gather_coord_values,
    find_proj
)
from . import data_sanitizer as sanitize
from .managers.proj_manager import ProjManager
from typing import Iterable, Union, Optional
from . import distance_funcs
from .errors import (
    DataWrongDimensionError,
    DirTypeError,
    SkeletonError,
    UnknownVariableError,
    UnknownCoordinateError,
    MissingDatasetError,
    ProjectionError,
)
import warnings
from collections.abc import Iterable
from typing import Iterable
from copy import deepcopy
from .decorators import (
    add_datavar,
    add_magnitude,
    add_mask,
    add_time,
    add_frequency,
    add_direction,
    add_coord,
)
from .iter import SkeletonIterator
from geo_skeletons.errors import ProjectionError, UnknownVariableError
from geo_skeletons import dask_computations, dir_conversions
import itertools
import dask.array as da
import geo_parameters as gp
from geo_parameters.metaparameter import MetaParameter
from geo_parameters.model_aliases import WAM
from .distance_funcs import distance_2points
import pandas as pd
from copy import deepcopy
from . import compute_funcs
from geo_skeletons.decoders.core_decoders import find_parameter_straight_up, find_opposite_direction, find_period_inverse, find_rotated_component
from pyproj import CRS
CoordinateValue = Union[Iterable[float], Iterable[int], float, int]
CRSValue = Union[int, str, tuple[int, str], dict, CRS]
class Skeleton:
    """Contains methods and data of the spatial x,y / lon, lat coordinates and
    makes possible conversions between them.

    Keeps track of the native structure of the grid (cartesian UTM / sperical).
    """

    chunks = None

    def __init__(
        self,
        x: Optional[CoordinateValue] = None,
        y: Optional[CoordinateValue] = None,
        lon: Optional[CoordinateValue] = None,
        lat: Optional[CoordinateValue] = None,
        name: str = "LonelySkeleton",
        crs: Optional[CRSValue] = None,
        chunks: Optional[Union[tuple[int], str]] = None,
        **kwargs,
    ) -> None:
        self._init_structure(x, y, lon, lat, **kwargs)
        self._init_managers(crs=crs, chunks=chunks)
        self._init_metadata(name=name)
        self._u_v_buffer: dict[str, np.ndarray] = {}

    def _init_structure(self, x: Optional[CoordinateValue] = None, y: Optional[CoordinateValue] = None, lon: Optional[CoordinateValue] = None, lat: Optional[CoordinateValue] = None, **kwargs) -> None:
        """Determines grid type (Cartesian/Spherical), generates a DatasetManager
        and initializes the Xarray dataset within the DatasetManager.

        The initial coordinates and variables are read from the method of the
        subclass (e.g. PointSkeleton)
        """

        # Don't want to alter the CoordManager of the class
        if not self.core._is_initialized():
            self.core = deepcopy(self.core)  # Makes a copy of the class coord_manager
            self.meta = self.core.meta

        # # The manager will contain the Xarray Dataset
        if self.ds() is None:
            self._ds_manager = DatasetManager(self.core)
        else:
            self._ds_manager.coord_manager = self.core
        
        self.meta._ds_manager = self._ds_manager

        x, y, lon, lat, kwargs = sanitize.sanitize_input(
            x, y, lon, lat, self.is_gridded(), **kwargs
        )

        x_str, y_str, xvec, yvec = sanitize.will_grid_be_spherical_or_cartesian(
            x, y, lon, lat
        )
        self.core.x_str = x_str
        self.core.y_str = y_str

        # Reset initial coordinates and data variables (default are 'x','y' but might now be 'lon', 'lat')
        self.core._set_initial_coords(self._initial_coords(spherical=(x_str == "lon")))
        self.core._set_initial_vars(self._initial_vars(spherical=(x_str == "lon")))

        self._ds_manager.create_structure(x=xvec, y=yvec, new_coords=kwargs)

    def _init_managers(self, crs: CRSValue, chunks: Union[tuple[int], str]) -> None:
        """Initialized a DirTypeManager, UTMManager and DaskManager, and sets a UTM-zone"""
        if chunks is None:
            if hasattr(self, "_chunks"):  # Set by @activate_dask-decorator
                chunks = self._chunks
        
        self.dask = DaskManager(skeleton=self, chunks=chunks)
        lon, lat = self.lonlat(strict=True)
        x, y = self.xy(strict=True)
        self.proj = ProjManager(crs=crs, lon=lon, lat=lat, x=x, y=y,metadata_manager=self.meta, coordinate_manager=self.core)

        self.core.proj = self.proj
        # if utm is not None:
        #     self.proj.set_utm(utm)
        # elif not self.core.is_projected():
        #     self.proj.reset_utm()
        self.resample = ResampleManager(self)
        self._ql_manager = QuickLookManager(self)

    def _init_metadata(self, name: str) -> None:
        """Initialized the metadata by using availabe metadata in the GeoParameters"""
        for coord_name in self.core.all_objects("all"):
            metavar = self.core.get(coord_name).meta
            if metavar is not None:
                self.meta.append(metavar.meta_dict(), coord_name)

            if self.core.get(coord_name).coord_group in ['all', 'spatial', 'grid'] and coord_name not in ['inds', 'time']:
                self.meta.append({'grid_mapping': 'crs'}, coord_name)

        self.meta.append({"name":name})


    @classmethod
    def add_time(cls, grid_coord: bool = True, cls_name: Optional[str] = None) -> "Skeleton":
        """Creates a new class with a time variable added.

        Args:
            grid_coord (bool, optional): Whether to add the time variable as a grid coordinate. Defaults to True.

        Returns:
            Skeleton: A new class with the time variable added.

        Examples:
            Equivalent to using:

            >>> from geo_skeletons.decorators import add_time
            >>> @add_time()
            >>> class NewClass(OldClass):
            >>>     pass
        """
        cls_name = cls_name or _modified_name(cls.__name__)
        new_cls = type(cls_name, (cls,), {})
        return add_time(grid_coord=grid_coord)(new_cls)

    @classmethod
    def add_frequency(
        cls, name: Union[str, MetaParameter] = gp.wave.Freq, grid_coord: bool = False, cls_name: Optional[str] = None
    ) -> "Skeleton":
        """Creates a new class with a frequency variable added.

        Args:
            name (Union[str, MetaParameter], optional): Name of the frequency variable. Defaults to `gp.wave.Freq`.
            grid_coord (bool, optional): Whether to add the frequency variable as a grid coordinate. Defaults to False.

        Returns:
            Skeleton: A new class with the frequency variable added.

        Examples:
            Equivalent to using:

            >>> from geo_skeletons.decorators import add_frequency
            >>> @add_frequency()
            >>> class NewClass(OldClass):
            >>>     pass
        """

        cls_name = cls_name or _modified_name(cls.__name__)
        new_cls = type(cls_name, (cls,), {})
        return add_frequency(name=name, grid_coord=grid_coord)(new_cls)

    @classmethod
    def add_direction(
        cls,
        name: Union[str, MetaParameter] = gp.wave.Dirs,
        grid_coord: bool = False,
        dir_type: Optional[bool] = None,
        cls_name: Optional[str] = None
    ) -> "Skeleton":
        """Creates a new class with a direction variable added.

        Args:
            name (Union[str, MetaParameter], optional): Name of the direction variable. Defaults to `gp.wave.Dirs`.
            grid_coord (bool, optional): Whether to add the direction variable as a grid coordinate. Defaults to False.
            dir_type (Optional[bool], optional): Type of the direction variable, if applicable. Defaults to None.

        Returns:
            Skeleton: A new class with the direction variable added.

        Examples:
            Equivalent to using:

            >>> from geo_skeletons.decorators import add_direction
            >>> @add_direction()
            >>> class NewClass(OldClass):
            >>>     pass
        """

        cls_name = cls_name or _modified_name(cls.__name__)
        new_cls = type(cls_name, (cls,), {})
        return add_direction(name=name, grid_coord=grid_coord, dir_type=dir_type)(
            new_cls
        )

    @classmethod
    def add_coord(
        cls,
        name: Union[str, MetaParameter] = "dummy",
        grid_coord: bool = False,
        cls_name: Optional[str] = None,
    ) -> "Skeleton":
        """Creates a new class with a coordinate added.

        Args:
            name (Union[str, MetaParameter], optional): Name of the coordinate to add. Defaults to "dummy".
            grid_coord (bool, optional): Whether to add the coordinate as a grid coordinate. Defaults to False.

        Returns:
            Skeleton: A new class with the coordinate added.

        Examples:
            Equivalent to using:

            >>> from geo_skeletons.decorators import add_coord
            >>> @add_coord('new_coord')
            >>> class NewClass(OldClass):
            >>>     pass
        """

        cls_name = cls_name or _modified_name(cls.__name__)
        new_cls = type(cls_name, (cls,), {})
        return add_coord(name=name, grid_coord=grid_coord)(new_cls)

    @classmethod
    def add_datavar(
        cls,
        name: Union[Union[str, MetaParameter], list[Union[str, MetaParameter]]],
        coord_group: Union[str, list[str]] = "all",
        default_value: Union[float, list[float]] = 0.0,
        cls_name: Optional[str] = None,
    ) -> "Skeleton":
        """Creates a new class with a data variable added.

        Args:
            name (Union[Union[str, MetaParameter], list[Union[str, MetaParameter]]]): Name of the data variable.
            coord_group (Union[str, list[str]], optional): Coordinate group for the variable. Must be one of 'all', 'spatial', 'grid', or 'gridpoint'. Defaults to "all".
            default_value (Union[float, list[float]], optional): Default value for the data variable. Defaults to 0.0.

        Returns:
            Skeleton: A new class with the data variable added.

        Examples:
            Equivalent to using:

            >>> from geo_skeletons.decorators import add_datavar
            >>> @add_datavar('new_var')
            >>> class NewClass(OldClass):
            >>>     pass
        """

        cls_name = cls_name or _modified_name(cls.__name__)
        new_cls = type(cls_name, (cls,), {})
        if not isinstance(name, list):
            name = [name]

        if not isinstance(coord_group, list):
            coord_group = [coord_group] * len(name)
        if not isinstance(default_value, list):
            default_value = [default_value] * len(name)
        
        for na, cg, dv in zip(name, coord_group, default_value):
            new_cls = add_datavar(
                name=na, coord_group=cg, default_value=dv
            )(new_cls)
        
        return new_cls
    
    @classmethod
    def add_magnitude(
        cls,
        name: Union[str, MetaParameter],
        x: Optional[str] = None,
        y: Optional[str] = None,
        direction: Optional[Union[str, MetaParameter]] = None,
        dir_type: Optional[str] = None,
        cls_name: Optional[str] = None,
    ) -> "Skeleton":
        """Creates a new class with a data variable for magnitude added.

        Args:
            name (Union[str, MetaParameter]): Name of the magnitude.
            x (str): Name of an already set variable to be used as the x-component.
            y (str): Name of an already set variable to be used as the y-component.
            direction (Optional[Union[str, MetaParameter]], optional): 
                Name of the direction associated with the magnitude. Defaults to None.
            dir_type (Optional[str], optional): Type of the directional parameter. 
                Must be one of 'from', 'to', or 'math'. Automatically parsed 
                if `name` is a `MetaParameter`. Defaults to None.

        Returns:
            Skeleton: A new class with the specified magnitude and direction added.

        Examples:
            If `OldClass` has data variables 'u' and 'v', the following:

            >>> NewClass = OldClass.add_magnitude(
            >>>     name='mag', x='u', y='v', direction='dir', dir_type='from'
            >>> )

            Is equivalent to using:

            >>> from geo_skeletons.decorators import add_magnitude
            >>> @add_magnitude(name='mag', x='u', y='v', direction='dir', dir_type='from')
            >>> class NewClass(OldClass):
            >>>     pass
        """

        cls_name = cls_name or _modified_name(cls.__name__)
        new_cls = type(cls_name, (cls,), {})
        return add_magnitude(
            name=name, x=x, y=y, direction=direction, dir_type=dir_type
        )(new_cls)

    @classmethod
    def add_mask(
        cls,
        name: Union[str, MetaParameter],
        default_value: int = 0,
        coord_group: str = "grid",
        opposite_name: Optional[Union[str, MetaParameter]] = None,
        triggered_by: Optional[str] = None,
        valid_range: tuple[float] = (0.0, None),
        range_inclusive: bool = True,
        cls_name: Optional[str] = None,
    ) -> "Skeleton":
        """Creates a new class with a mask added.

        Args:
            name (Union[str, MetaParameter]): Name of the mask.
            default_value (int, optional): Default value for the mask. 
                Can be 0 or 1 (False or True). Defaults to 0.
            coord_group (str, optional): Coordinate group for the mask. 
                Must be one of 'all', 'spatial', 'grid', or 'gridpoint'. 
                Defaults to 'grid'.
            opposite_name (Optional[Union[str, MetaParameter]], optional): 
                The name of the opposite mask, if applicable (e.g., 'land' 
                when `name` is 'sea'). Defaults to None.
            triggered_by (Optional[str], optional): Name of the variable 
                that triggers the mask (e.g., 'land_mask' might be triggered 
                by setting the variable 'hs'). Defaults to None.
            valid_range (tuple[float], optional): Range of values for the 
                triggered variable that define the mask. Use `None` to 
                indicate infinity. Defaults to (0.0, None).
            range_inclusive (bool, optional): If `True`, the `valid_range` 
                includes boundary values (e.g., `(0.0, None)` includes all 
                non-negative values). Defaults to True.

        Returns:
            Skeleton: A new class with the specified mask added.

        Examples:
            Equivalent to using:

            >>> from geo_skeletons.decorators import add_mask
            >>> @add_mask(name='land')
            >>> class NewClass(OldClass):
            >>>     pass
        """

        cls_name = cls_name or _modified_name(cls.__name__)
        new_cls = type(cls_name, (cls,), {})
        return add_mask(
            name=name,
            default_value=default_value,
            coord_group=coord_group,
            opposite_name=opposite_name,
            triggered_by=triggered_by,
            valid_range=valid_range,
            range_inclusive=range_inclusive,
        )(new_cls)

    @classmethod
    def project_class(cls, cls_name: Optional[str] = None) -> "Skeleton":
        """Creates a projected version of the class."""
        cls_name = cls_name or cls.__name__+'LonLat'
        new_cls = create_new_class(cls, cls, projected=True)
        return new_cls

    @classmethod
    def unproject_class(cls, cls_name: Optional[str] = None) -> "Skeleton":
        """Creates a projected version of the class."""

        cls_name = cls_name or cls.__name__ + 'XY'
        new_cls = create_new_class(cls, cls, projected=False)
        
        new_cls = type(cls_name, (new_cls,), {})
        return new_cls

    @classmethod
    def from_coord_dict(cls, coord_dict: dict) -> "Skeleton":
        """Creates an empty version of the class from a dictionary containing the coordinates"""
        return cls(**coord_dict)

    @classmethod
    def from_netcdf(
        cls, 
        filename: str,         
        chunks: Optional[Union[tuple[int], str]] = None,
        only_vars: Optional[list[str]] = None,
        ignore_vars: Optional[list[str]] = None,
        keep_ds_names: bool = False,
        decode_cf: bool = True,
        core_aliases: dict[Union[MetaParameter, str], str] = None,
        ds_aliases: dict[str, Union[MetaParameter, str]] = None,
        dynamic: bool = False,
        verbose: Optional[bool] = None,
        meta_dict: dict = None,
        name: Optional[str] = None, 
        crs: Optional[CRSValue] = None,
        **kwargs) -> "Skeleton":
        """Generates an instance of the Skeleton class from a NetCDF file.

        This method reads a NetCDF file into an xarray Dataset and uses the `from_ds` method 
        to create the Skeleton instance. The `name` attribute for the Skeleton is set based 
        on the following priority:
        1. The `name` argument passed to this method.
        2. The `name` attribute of the xarray Dataset (if available).
        3. A default name indicating the file it was created from (`"created_from_<filename>"`).

        Args:
            filename (str): Path to the NetCDF file to read.
            chunks (Optional[Union[tuple[int], str]], optional): Chunk size for the Dataset. Can be a tuple of integers or a string. Defaults to None.
            only_vars (Optional[list[str]], optional): List of variable names in the NetCDF file to include. If `None`, all variables are read. Defaults to None.
            ignore_vars (Optional[list[str]], optional): List of variable names in the NetCDF file to exclude. Defaults to None.
            keep_ds_names (bool, optional): If `True`, uses the NetCDF variable names instead of the Skeleton's default short names. Defaults to False.
            decode_cf (bool, optional): Whether to allow decoding of CF (Climate and Forecast) standard names. Defaults to True.
            core_aliases (dict[Union[MetaParameter, str], str], optional): A dictionary mapping existing Skeleton variables to variables in the NetCDF file. Defaults to None.
            ds_aliases (dict[str, Union[MetaParameter, str]], optional): A dictionary describing NetCDF variables in terms of geo-parameters or strings. Defaults to None.
            dynamic (bool, optional): If `True`, allows the creation of new data variables. Otherwise, limits operations to existing variables. Defaults to False.
            verbose (bool, optional): If `True`, provides detailed output during the process. If `None`, falls back to the global verbosity setting. Defaults to the global setting, which is `False` unless explicitly changed.
            meta_dict (dict, optional): Metadata dictionary to provide additional information. Defaults to None.
            name (Optional[str], optional): Name to give to the Skeleton instance. If not provided, the name is determined from the Dataset or the filename. Defaults to None.
            **kwargs: Additional keyword arguments, such as missing coordinates, passed to the `from_ds` method.

        Returns:
            Skeleton: A new Skeleton instance generated from the NetCDF file.

        Notes:
            This method is a wrapper around the `from_ds` method. For detailed information on 
            the parameters and functionality, refer to the documentation for `from_ds`.

        Examples:
            Basic usage:
            >>> new_instance = SkeletonClass.from_netcdf("example.nc")

            Specifying additional options:
            >>> new_instance = SkeletonClass.from_netcdf(
            >>>     "example.nc",
            >>>     only_vars=["temperature", "salinity"],
            >>>     core_aliases={"temp": "temperature"},
            >>>     name="Ocean Data",
            >>> )
        """
        ds = xr.open_dataset(filename)
        if hasattr(ds, 'name'):
            ds_name = ds.name
        else:
            ds_name = None
        name = name or ds_name or f"created_from_{filename}"

        return cls.from_ds(
            ds=ds,
            chunks=chunks,
            only_vars=only_vars,
            ignore_vars=ignore_vars,
            keep_ds_names=keep_ds_names,
            decode_cf=decode_cf,
            core_aliases=core_aliases,
            ds_aliases=ds_aliases,
            dynamic=dynamic,
            verbose=verbose,
            meta_dict=meta_dict,
            name=name,
            crs=crs,
            **kwargs
        )

    @classmethod
    def from_ds(
        cls,
        ds: xr.Dataset,
        chunks: Optional[Union[tuple[int], str]] = None,
        only_vars: Optional[list[str]] = None,
        ignore_vars: Optional[list[str]] = None,
        keep_ds_names: bool = False,
        decode_cf: bool = True,
        core_aliases: dict[Union[MetaParameter, str], str] = None,
        ds_aliases: dict[str, Union[MetaParameter, str]] = None,
        dynamic: bool = False,
        verbose: Optional[bool] = None,
        meta_dict: dict = None,
        name: Optional[str] = None,
        priority: str = 'components',
        crs: Optional[CRSValue] = None,
        **kwargs,
    ) -> "Skeleton":
        """Generates an instance of a Skeleton from an xarray Dataset.

        Args:
            ds (xr.Dataset): The xarray Dataset from which the Skeleton instance is created.
            chunks (Optional[Union[tuple[int], str]], optional): Chunk size for the Dataset. Can be a tuple of integers or a string.
            only_vars (Optional[list[str]], optional): List of variable names in the Dataset to read. If `None`, all variables are read. Defaults to None.
            ignore_vars (Optional[list[str]], optional): List of variable names in the Dataset to ignore. Defaults to None.
            keep_ds_names (bool, optional): If `True`, uses the Dataset variable names instead of the Skeleton's default short names. Defaults to False.
            decode_cf (bool, optional): Whether to allow decoding of CF standard names. Defaults to True.
            core_aliases (dict[Union[MetaParameter, str], str], optional): A dictionary mapping existing Skeleton variables to variables in the Dataset. Defaults to None.
            ds_aliases (dict[str, Union[MetaParameter, str]], optional): A dictionary describing Dataset variables in terms of geo-parameters or strings. Defaults to None.
            dynamic (bool, optional): If `True`, allows the creation of new data variables. Otherwise, limits operations to existing variables. Defaults to False.
            verbose (Optional[bool], optional): If `True`, provides detailed output during the process. If `None`, falls back to the global verbosity setting. Defaults to the global setting, which is `False` unless explicitly changed.
            meta_dict (dict, optional): Dictionary to set metadata to the Skeleton. Defaults to None.
            name (Optional[str], optional): Name to give to the Skeleton instance. Defaults to None.
            priority (str, optional): Determines whether to prioritize 'components' or 'magdir' when both are present in the Dataset. Defaults to 'components'.
            **kwargs: Additional keyword arguments, such as missing coordinates.

        Returns:
            Skeleton: A new Skeleton instance generated from the provided Dataset.

        Notes:
            **only_vars and ignore_vars**:
            - `only_vars` specifies the variables to include from the Dataset. Defaults to `[]` (all variables are read).
            - `ignore_vars` specifies the variables to exclude from the Dataset. Defaults to `[]`.

            **keep_ds_names**:
            - This is used in combination with `dynamic = True` to create variables.
            - If `True`, the variable names in the Dataset are preserved in the Skeleton.
            - If `False`, the Skeleton uses default short names for the variables.

            **core_aliases**:
            Maps existing Skeleton variables to Dataset variables. Example mappings:
            - `{'hs': 'Hm0'}`: Reads the Dataset variable 'Hm0' and maps it to the Skeleton variable 'hs'.
            - `{gp.wave.Hs: 'Hm0'}`: Reads the Dataset variable 'Hm0' and maps it to the geo-parameter `gp.wave.Hs` in the Skeleton.

            **ds_aliases**:
            Describes Dataset variables in terms of geo-parameters or strings. 
            Generally preferrable to using `core_aliases`, especially with geo-parameters, since they add a generic descrition of the xr.Dataset that can be used with many classe.
            Example mappings:
            - `{'Hm0': 'hs'}`: Reads the Dataset variable 'Hm0' and sets it as the Skeleton variable 'hs'.
            - `{'Hm0': gp.wave.Hs}`: Reads the Dataset variable 'Hm0' and creates a Skeleton variable using metadata from `gp.wave.Hs`.
            - `{'Hm0': gp.wave.Hs('hsig')}`: Reads the Dataset variable 'Hm0' and creates (if dynamic) a Skeleton variable 'hsig' using metadata from `gp.wave.Hs`.

            **Known Relationships in geo-parameters**:
            This method uses internal relationships defined in the geo-parameters module. For example:
            - `gp.wave.Tp` can be read using `gp.wave.Fp` in the Dataset (known inverse relationship).
            - `gp.wind.WindDir` can be read using `gp.wind.WindDirTo` (known opposite direction).
            - `gp.wind.WindDir` can also be read using `gp.wind.XWind` and `gp.wind.YWind` (known components).

            **Known Aliases**:
            The method uses an internal set of known aliases for parameters. However, relying on these mappings is not recommended, as they are not exhaustive. It's better to use the `ds_aliases` argument to explicitly define mappings for each variable. Examples of known aliases:
            - `'lon' <-> 'longitude' <-> gp.grid.Lon`
            - `'hs' <-> 'swh' <-> 'hm0' <-> 'hsig' <-> 'h13' <-> 'vhm0' <-> gp.wave.Hs`
            - `'xwnd' <-> gp.wind.XWind`
            - `'Pdir'` is not mapped due to ambiguity (to/from direction).
            - `'Tm'` is not mapped due to ambiguity between `gp.wave.Tm01` and `gp.wave.Tm_10`.

            **Providing Missing Coordinates**:
            Missing coordinates can be provided using `**kwargs`. For example:
            - If the 'z' coordinate is missing from the Dataset:
            >>> new_instance = SkeletonClass.from_ds(ds, z=[1, 2, 3])

        Examples:
            Basic usage:
            >>> new_instance = SkeletonClass.from_ds(ds)

            Using `core_aliases` and `ds_aliases`:
            >>> new_instance = SkeletonClass.from_ds(
            >>>     ds,
            >>>     core_aliases={'hs': 'Hm0'},
            >>>     ds_aliases={'Hm0': gp.wave.Hs}
            >>> )
    """

        meta_dict = meta_dict or {}
        core_aliases = core_aliases or {}
        ds_aliases = ds_aliases or {}
        if isinstance(ds_aliases, str):
            if ds_aliases.lower() == 'wam':
                ds_aliases = WAM 
        only_vars = only_vars or []
        ignore_vars = ignore_vars or []

        if dynamic:  # Try to decode variables from the dataset
            cls = create_new_class_dynamically(
                cls=cls,
                ds=ds,
                only_vars=only_vars,
                ignore_vars=ignore_vars,
                keep_ds_names=keep_ds_names,
                decode_cf=decode_cf,
                core_aliases=core_aliases,
                ds_aliases=ds_aliases,
                extra_coords=kwargs,
                verbose=verbose,
            )

        # See if we can decode any projection
        if crs is None:
            if logger.is_verbose(verbose):
                logger.log.info('Trying to decode crs from dataset...')
            proj_obj, orig_data = find_proj(ds, verbose=verbose)
            
        else:
            if logger.is_verbose(verbose):
                logger.log.info("'crs' provided. Using that instead of looking in dataset...")
            proj_obj = crs

        
        # These are the mappings identified in the ds. Might miss some that are provided as keywords
        (
            core_coords_to_ds_coords,
            core_vars_to_ds_vars,
            coords_needed,
        ) = identify_core_in_ds(
            cls.core,
            ds,
            aliases=core_aliases,
            ds_aliases=ds_aliases,
            ignore_vars=ignore_vars,
            only_vars=only_vars,
            allowed_misses=list(kwargs.keys()),
            verbose=verbose,
            priority=priority,
            proj_obj=proj_obj
        )
        coords = gather_coord_values(
            coords_needed, ds, core_coords_to_ds_coords, extra_coords=kwargs
        )
        resubmit = False

        if cls.is_gridded():
            for key in ['lat', 'lon', 'x','y']:
                val = coords.get(key)
                val = np.atleast_1d(val)
                if val is not None and len(val) > 1 and val[0]> val[-1]:
                    logger.log.info(f'Variable {core_coords_to_ds_coords.get(key)} is not monotonically increasing. Flipping!')
                    ds = ds.isel(**{core_coords_to_ds_coords.get(key):slice(None, None, -1)})
                    resubmit = True

            if resubmit:
                return cls.from_ds(ds=ds, chunks=chunks, only_vars = only_vars, ignore_vars = ignore_vars, 
                                    keep_ds_names= keep_ds_names,
                                    decode_cf = decode_cf, 
                                    core_aliases=core_aliases,
                                    ds_aliases = ds_aliases,
                                    dynamic = dynamic,
                                    verbose=verbose,
                                    meta_dict=meta_dict,
                                    name=name, 
                                    **kwargs)


        name = name or ds.attrs.get("name")
        points = cls(**coords, chunks=chunks, name=name)
        # Lengths needed for matching coordinates with wrong name
        # We do this instead of reading the lengths of the arrays directyl
        # Reason is that we want 'inds' for PointSkeletons etc
        core_lens = {c: len(points.get(c)) for c in points.core.coords("all")}

        # We might have some trivial 'x': 'x' mapping even though longitude is set, so remove note needed mappings
        core_coords_to_ds_coords = {
            c: v for (c, v) in core_coords_to_ds_coords.items() if c in coords_needed
        }
        # Remap the names of the Dataset dimension so that we can traspose data when setting
        ds_remapped_coords, __ = remap_coords_of_ds_vars_to_skeleton_names(
            ds, cls.core, core_vars_to_ds_vars, core_coords_to_ds_coords, core_lens
        )

        if crs is None:
            points.proj._original_ds_proj_data = orig_data

        if proj_obj and points.proj.crs() != points.proj.to_crs(proj_obj):
            if points.core.is_projected():
                if logger.is_verbose(verbose):
                    logger.log.info(f'Setting projection as: {proj_obj}')
                points.proj.set(proj_obj, verbose=verbose)
        elif points.core.is_projected():
            if logger.is_verbose(verbose):
                logger.log.warning('Could not decode any projection for the cartesian data!')
        # Set data
        points = set_core_vars_to_skeleton_from_ds(
            points,
            ds,
            core_vars_to_ds_vars,
            ds_remapped_coords,
            verbose=verbose,
            meta_dict=meta_dict,

        )

        metadata = meta_dict.get("_global_") or ds.attrs

        metadata = {key: value for key, value in metadata.items() if key != 'name'}
        points.meta.append(metadata)



        return points

    def compute(self) -> None:
        self.dask.deactivate(dechunk=True)

    def quicklook(self, proj: str = None, compare: "Skeleton" = None, contour: bool = False, mag: bool=None, dir: bool=False, arrows: bool=None, arrow_vars: dict[str, str] = None, wrt: Optional[str]=None, sparse: bool=True, show: bool=True, coastline: bool=True, res: str='auto', compare_colors: list[str]=None, compare_markers: list[str]=None, compare_sizes: list[float]=None, compare_labels: list[str]=None) -> None:
        """Generates a quick visualization of the data in the Skeleton instance.

        If a time variable is present, the first time instance is displayed. This method 
        provides options for plotting projections, magnitudes, directions, arrows, and 
        comparisons with another Skeleton instance.

        Args:
            proj (str, optional): Projection for the plot. Can be one of:
                - `'lonlat'`: Longitude-latitude projection.
                - `'crs'`: Projected or rotated projection.
                If `None`, uses the default projection of the data. Defaults to None.
            compare ("Skeleton", optional): Another Skeleton instance to compare with. 
                The points of the comparison Skeleton are plotted in the same projection 
                to visualize geographical placement. Defaults to None.
            contour (bool, optional): If `True`, uses contour-type plots. If `False`, 
                uses scatter-type plots. Defaults to True.
            mag (bool, optional): If `True`, plots magnitudes instead of components. 
                Defaults to True.
            dir (bool, optional): If `True`, plots directions instead of components. 
                Defaults to False.
            arrows (bool, optional): If `True`, overlays arrows on top of the magnitudes 
                to show direction. Defaults to True.
            arrow_vars (dict[str, str], optional): A dictionary defining which directional 
                variable to use for plotting arrows on top of a data variable. For example:
                - `{'hs': 'dirp'}`: Plots peak wave direction (`dirp`) on top of significant 
                wave height (`hs`).
                If `None`, no specific arrow variables are defined. Defaults to None.
            wrt (Optional[str], optional): The reference coordinate system or variable with 
                respect to which directions and arrows should be plotted. Defaults to None.
            sparse (bool, optional): If `True`, plots only a sparse set of arrows (e.g., 
                25 arrows in each direction) instead of plotting arrows at every grid point. 
                Defaults to True.
            show (bool, optional): If `True`, displays the plot immediately. If `False`, 
                the plot is generated but not displayed. Defaults to True.

        Returns:
            None: This method does not return anything. It generates and optionally displays 
            a plot of the data.

        Examples:
            Basic usage:
            >>> skeleton.quicklook()

            Forcing a longitude-latitude projection:
            >>> skeleton.quicklook(proj='lonlat')

            Comparing with another Skeleton instance:
            >>> skeleton.quicklook(compare=other_skeleton)

            Plotting magnitudes with directional arrows:
            >>> skeleton.quicklook(mag=True, arrows=True, arrow_vars={'hs': 'dirp'})

            Plotting directional arrows from the `dirp` variable (has to have a `dir_type` e.g. from a geo-parameter) on top of the `hs` variable:
            >>> skeleton.quicklook(arrow_vars={'hs': 'dirp'})

        """
        self._ql_manager.start(proj, compare, contour, mag, dir, arrows, arrow_vars, wrt, sparse, show, coastline, res, compare_colors, compare_markers, compare_sizes, compare_labels)

    def absorb(self, skeleton_to_absorb: Union["Skeleton",list["Skeleton"]], dim: Optional[str]=None):
        """Absorbs another Skeleton object along a specified dimension.

        This method combines the data from the current Skeleton instance with the 
        data from another Skeleton instance (`skeleton_to_absorb`) along the specified 
        dimension (`dim`). For `PointSkeleton` instances, if `dim='inds'` is provided, 
        the `inds` variable is reorganized to account for the absorbed data.

        Args:
            skeleton_to_absorb ("Skeleton"): The Skeleton instance to be absorbed into the current instance.
            dim (str): The dimension along which the absorption will take place. 
                - For `PointSkeleton`, if `dim='inds'`, the `inds` variable of the 
                absorbed Skeleton is adjusted to align with the existing `inds`.

        Returns:
            Skeleton: A new Skeleton instance that combines the data from both Skeletons 
            along the specified dimension.

        Notes:
            - The method uses `xarray.concat` to combine the datasets of both Skeletons 
            along the given dimension, ensuring that data variables are minimally 
            concatenated (`data_vars="minimal"`).
            - The resulting Skeleton is sorted by the specified dimension for consistency.
            - If the Skeleton is not gridded and `dim='inds'`, the `inds` variable of 
            `skeleton_to_absorb` is reorganized by appending the indices to match the existing `inds` of the current Skeleton.

        Examples:
            Absorbing one Skeleton into another along the 'time' dimension:
            >>> new_skeleton = skeleton.absorb(other_skeleton, dim='time')

            For a `PointSkeleton`, reorganizing the `inds` dimension:
            >>> new_skeleton = skeleton.absorb(other_skeleton, dim='inds')
        """
        def find_coordinates_that_are_not_equal(skeleton1, skeleton2):
            not_close = []
            for coord in skeleton1.core.coords():
                if coord == 'inds':
                    if skeleton1.nx() != skeleton2.ny():
                        not_close.append(coord)    
                    else:
                        x_eq = np.all(np.isclose(skeleton1.x(native=True), skeleton2.x(native=True)))
                        y_eq = np.all(np.isclose(skeleton1.y(native=True), skeleton2.y(native=True)))
                        if not (x_eq and y_eq):
                            not_close.append(coord)
                else:
                    if not np.all(np.isclose(skeleton1.get(coord), skeleton2.get(coord))):
                        not_close.append(coord)

            return not_close

        if isinstance(skeleton_to_absorb, list):
            if len(skeleton_to_absorb) == 1:
                skeleton_to_absorb = skeleton_to_absorb[0]
            else:
                new_skeleton = self
                for skeleton in skeleton_to_absorb:
                    new_skeleton = new_skeleton.absorb(skeleton, dim=dim)
                return new_skeleton

        if dim is None:
            coords = find_coordinates_that_are_not_equal(self, skeleton_to_absorb)
            if self.is_gridded():
                if len(coords) == 1 and len(self.core.coords()) == 2:
                    dim = coords[0]
            else: 
                if len(coords) == 1:
                    dim = coords[0]

        if dim is None:
            raise ValueError("Define a dimension to absorb over ('dim'), since there are several options!")

        if not self.is_gridded() and dim == "inds":
            inds = skeleton_to_absorb.inds() + len(self.inds())
            skeleton_to_absorb.ds()["inds"] = inds

        new_skeleton = self.from_ds(
            xr.concat(
                [self.ds(), skeleton_to_absorb.ds()], dim=dim, data_vars="minimal"
            ).sortby(dim)
        )
        if not self.is_gridded() and skeleton_to_absorb.inds().min() > 0:
            inds = skeleton_to_absorb.inds() - len(self.inds())
            skeleton_to_absorb.ds()["inds"] = inds

        return new_skeleton

    def cut_to_area(self, skeleton: "GriddedSkeleton") -> "Skeleton":
        if not skeleton.is_gridded():
            raise SkeletonError('Can only cut to an area defined by a GriddedSkeleton')
        xstr, ystr = skeleton.core.x_str, skeleton.core.y_str
        x,y = skeleton.edges(xstr), skeleton.edges(ystr)
        if self.is_gridded() and self.proj.crs() == skeleton.proj.crs():
            return self.sel(**{xstr: slice(*x), ystr: slice(*y)})

        if skeleton.core.is_projected():
            points = self.ravel(proj='xy', crs=skeleton.proj.crs())
            points = points.sel(**{xstr: slice(*x), ystr: slice(*y)})

        else:
            points = self.ravel(proj='lonlat')
            points = points.sel(**{xstr: slice(*x), ystr: slice(*y)})
        if self.core.is_projected():
            return points.ravel(proj='xy', crs=self.proj.crs())
        else:
            return points.ravel(proj='lonlat')                
             
    
    def cut_to_common_times(self, skeleton_to_compare_with: "Skeleton") -> tuple["Skeleton", "Skeleton"]:
        """Restricts the Skeletons to their common time values.

        This method trims the current Skeleton and a provided Skeleton (`skeleton_to_compare_with`) 
        so that both cover only the time instances that are present in both Skeletons. It ensures 
        that the resulting Skeletons have identical time dimensions.

        Args:
            skeleton_to_compare_with ("Skeleton"): The Skeleton instance to compare with. 
                This Skeleton is trimmed to the common time values shared with the current Skeleton.

        Returns:
            tuple["Skeleton", "Skeleton"]: A tuple containing two Skeleton instances:
                - The first is the trimmed version of the current Skeleton.
                - The second is the trimmed version of `skeleton_to_compare_with`.
            Both Skeletons will have identical time dimensions.

        Raises:
            SkeletonError: If either the current Skeleton or `skeleton_to_compare_with` 
            does not have a time dimension.

        Notes:
            - The method ensures that both Skeletons are restricted to the intersection 
            of their respective time dimensions.
            - The comparison is performed using the `time` coordinate of the Skeletons.

        Examples:
            Cutting two Skeletons to their common time values:
            >>> skeleton1, skeleton2 = skeleton1.cut_to_common_times(skeleton2)

            After this operation, both `skeleton1` and `skeleton2` will have identical 
            times, allowing for direct comparisons or further operations.

        """
        if not "time" in skeleton_to_compare_with.core.coords():
            raise SkeletonError("Provided Skeleton does not have a time dimension!")
        if not "time" in self.core.coords():
            raise SkeletonError("Skeleton does not have a time dimension!")
        common_times = (
            self.time(data_array=True) - skeleton_to_compare_with.time(data_array=True)
        ).time.values

        return self.sel(time=common_times), skeleton_to_compare_with.sel(
            time=common_times
        )

    def dropnan(self, var: Optional[Union[str, list[str]]]=None):
        """Returns a skeleton with all NaN-values dropped for certain variables."""
        if len(self.core.data_vars()) == 0:
            raise SkeletonError(f"No data variables present. Can't drop NaN-values.")
        if var is None:
            if len(self.core.data_vars()) == 1:
                var = self.core.data_vars()[0]
            else:
                raise ValueError(f"Several data variables present ({self.core.data_vars()}). Choose one or several explicitly.")

        data = self.ravel()

        if  isinstance(var, str):
            var = [var]

        for v in var:
            mask = np.logical_not(np.isnan(data.get(v)))
            inds = np.where(mask)[0]
            data = data.isel(inds=inds)

        return data
            
    def fillnan(self, val, var: Optional[Union[str, list[str]]]=None):
        """Returns a skeleton with all NaN-values dropped for certain variables."""
        
        if len(self.core.data_vars()) == 0:
            raise SkeletonError(f"No data variables present. Can't drop NaN-values.")
        data = deepcopy(self)
        if var is None:
            var = data.core.data_vars()
            var = [dv for dv in var if dv not in self._ds_manager.empty_vars()]
        elif not isinstance(var, list):
            var = [var]

        for v in var:
            if data.get(v) is not None: 
                mask = np.isnan(data.get(v))
                data.apply_mask(mask, val, var=v)

        return data

    def _determine_slice_inds(self, x_slice, y_slice, x: str, y: str) -> np.ndarray:
        """Determines the indeces of e.g. a lon-slice for a PointSkeleton"""
        if x_slice is None and y_slice is None:
            return None
        
        x_not_a_slice = x_slice is not None and not isinstance(x_slice, slice)
        y_not_a_slice = y_slice is not None and not isinstance(y_slice, slice)

        if x_not_a_slice and y_not_a_slice and len(np.atleast_1d(x_slice)) == len(np.atleast_1d(y_slice)):
            inds_dict = self.yank_point(**{x: x_slice, y: y_slice})
            return inds_dict["inds"]

        x_inds = _determine_inds(x_slice, self.get(x, strict=False))
        y_inds = _determine_inds(y_slice, self.get(y, strict=False))

        return np.array(list(set(x_inds).intersection(set(y_inds))))
        

    def _determine_gridded_slice_inds(self, x_slice, y_slice, x:str, y:str) -> np.ndarray:
        """Determines the inds for a slice if we are using lon/lat to select in a projected grid or vice versa"""
        if x_slice is None and y_slice is None:
            return None, None
        only_one_given = x_slice is None or y_slice is None
        if only_one_given:
            if x_slice is not None and not isinstance(x_slice, slice) and len(np.atleast_1d(x_slice)) == 1:
                x_slice = slice(x_slice, x_slice)
            if y_slice is not None and not isinstance(y_slice, slice) and len(np.atleast_1d(y_slice)) == 1:
                y_slice = slice(y_slice, y_slice)

        
        if x_slice is None or isinstance(x_slice, slice):
            x_inds = _determine_inds(x_slice, self.ravel(verbose=False).get(x, strict=False))
        else:
            x_inds = None
        if y_slice is None or isinstance(y_slice, slice):
            y_inds = _determine_inds(y_slice, self.ravel(verbose=False).get(y, strict=False))
        else:
            y_inds = None

        if len(np.atleast_1d(x_inds)) == 0:
            raise SkeletonError(f"No x-points found! Consider using slightly tolerant slices instead of a single exact value.")
        if len(np.atleast_1d(y_inds)) == 0:
            raise SkeletonError(f"No y-points found! Consider using slightly tolerant slices instead of a single exact value.")

        if only_one_given:
            inds = np.array(list(set(x_inds).intersection(set(y_inds))))
            indy, indx = np.unravel_index(inds, self.size('spatial'))
            return indx, indy
       
        
        if x_inds is not None:
            x_slice = self.ravel(verbose=False).get(x, strict=False)[x_inds]
        if y_inds is not None:
            y_slice = self.ravel(verbose=False).get(y, strict=False)[y_inds]

        if not (x_inds is None and y_inds is None): # No slices given, only points. Then no expansion
            if len(np.atleast_1d(x_slice)) == 1:
                if len(np.atleast_1d(y_slice)) > 1:
                    x_slice = np.array([x_slice] * len(np.atleast_1d(y_slice)))

            if len(np.atleast_1d(y_slice)) == 1:
                        if len(np.atleast_1d(x_slice)) > 1:
                            y_slice = np.array([y_slice] * len(np.atleast_1d(x_slice)))

        if len(np.atleast_1d(x_slice)) == len(np.atleast_1d(y_slice)):
            inds_dict = self.yank_point(**{x: x_slice, y: y_slice})
            return inds_dict["inds_x"], inds_dict["inds_y"]
        else:
            
            raise ValueError(f"Give an equal amount of x ({len(np.atleast_1d(x_slice))}) and y ({len(np.atleast_1d(y_slice))}) coordinates")
    

    def _determine_var_slice_inds(self, name, var_slice):
        """Determines the indeces to slice using variable values if variable is 1D"""
        var_inds = _determine_inds(var_slice, self.get(name))
        return var_inds

    def apply_mask(self, mask: np.ndarray[bool], val, coord: Optional[str] = None, var: Optional[Union[str, list[str]]]=None) -> None:
        """Applies a value on a mask defined over a coordinate.
        
        mask: boolean mask
        val: value to set where mask is True
        coord[optional]: Over which coordinate the mask should be applied (defaults to spatial dimensions)"""
        coord = coord or 'spatial'
        
        if coord == 'spatial':
            size = self.size(coord)
        else:
            raise NotImplementedError(f"apply_mask only implemented for spatial coords for now!")
        
        

        if size != mask.shape:
            raise SkeletonError(f"The shape of the mask ({mask.shape}) doesn't fit the shape of '{coord}' ({size})!")

        if var is None:
            var = self.core.data_vars()
            var = [dv for dv in var if dv not in self._ds_manager.empty_vars()]
        elif not isinstance(var, list):
            var = [var]

        for v in var:
            data = self.get(v)
            data[mask] = val
            self.set(v, data)


        
        


    def sel(self, name: Optional[str] = None, **kwargs) -> "Skeleton":
        """Creates a new Skeleton instance by selecting subsets of the data based on specified criteria.

        This method enables slicing and subsetting of the Skeleton's data using coordinates 
        or variables. It internally calls the xarray `.sel` or `.isel` method to perform the selection on 
        the underlying xarray Dataset. Additionally, it supports slicing using variables with 
        only one non-trivial dimension, making it more flexible for datasets with non-standard 
        coordinates. 
        
        Especially it allows for slicing with lon/lat in unstructured data that is defined over and `inds` coordinate.

        Args:
            **kwargs: Keyword arguments specifying the selection criteria. These can include:
                - Coordinate-based slicing (e.g., `lon=slice(10, 20)` selects longitudes between 10 and 20).
                - Variable-based slicing for variables with only one non-trivial dimension.
                For example, if a variable `temperature` has only one dimension (`time`), 
                you can slice it directly (e.g., `temperature=slice(300, 310)`).

        Returns:
            Skeleton: A new Skeleton instance containing only the selected subset of data.

        Notes:
            - If the Skeleton is not gridded, slicing for longitude (`lon`), latitude (`lat`), 
            x-coordinates (`x`), or y-coordinates (`y`) is handled by determining the corresponding 
            indices (`inds`) first.
            - The method supports variable-based slicing for variables that have only one 
            non-trivial dimension. In such cases:
                - The method determines the intersection of the slicing indices for all 
                specified variables.
                - The resulting subset is based on the shared indices of those variables.
            - If a `time` coordinate is being sliced, the method internally switches to 
            `.isel()` to handle the selection by indices.
            - The method ensures that the resulting subset is returned as a new Skeleton instance.

        Examples:
            Selecting by coordinate ranges:
            >>> new_skeleton = skeleton.sel(lon=slice(10, 20), lat=slice(-5, 5))

            Selecting by a variable with one dimension (e.g., `temperature` based on `time`):
            >>> new_skeleton = skeleton.sel(temperature=slice(300, 310))

            Combining coordinate and variable-based slicing:
            >>> new_skeleton = skeleton.sel(lon=slice(10, 20), temperature=slice(300, 310))

            Selecting by indices for non-gridded Skeletons:
            >>> new_skeleton = skeleton.sel(inds=[1, 2, 3])

        Raises:
            - If a variable specified in the selection criteria has more than one non-trivial dimension, 
            it will not be sliced, as such slicing is not supported by this method.

        Implementation Details:
            - For non-gridded Skeletons, slicing coordinates like `lon` or `lat` involves 
            computing the corresponding `inds` (indices) using `_determine_slice_inds`.
            - Variable-based slicing is handled by identifying the intersection of indices 
            where the slicing condition is met.
            - For variables with a single non-trivial dimension, the method ensures that the 
            selection works seamlessly by restricting the data to the shared indices.
            - If the selection involves the `time` coordinate, the method switches to using 
            `.isel()` with the computed indices for efficiency and compatibility with xarray's methods.

        """
        


        # Xarray cant slice longitude and latitude if defined over inds
        lon_slice = kwargs.get("lon")
        lat_slice = kwargs.get("lat")
        x_slice = kwargs.get("x")
        y_slice = kwargs.get("y")
        
        
        if not self.is_gridded():
            slice_inds = self._determine_slice_inds(lon_slice, lat_slice, "lon", "lat")
            if slice_inds is None:
                slice_inds = self._determine_slice_inds(x_slice, y_slice, "x", "y")

            if lon_slice is not None:
                del kwargs["lon"]
            if lat_slice is not None:
                del kwargs["lat"]
            if x_slice is not None:
                del kwargs["x"]
            if y_slice is not None:
                del kwargs["y"]

            var_inds = None
            all_inds = None
            slicing_coord = ''
            new_kwargs = {}
            for key, value in kwargs.items():
                if key in self.core.non_coord_objects() and len(self.shape(key, squeeze=True)) == 1:
                    all_inds = np.array(range(self.shape(key, squeeze=True)[0]))
                    slicing_coord = self.coord_squeeze(self.core.coords(self.core.coord_group(key)))
                    found_inds = self._determine_var_slice_inds(key, value)
                    if var_inds is None:
                        var_inds = found_inds
                    else:
                        var_inds = np.array(list(set(found_inds).intersection(set(var_inds))))
                else:
                    new_kwargs[key] = value

            if slice_inds is None:
                inds = all_inds if all_inds is not None else self.inds()
            else:
                inds = slice_inds

            if var_inds is not None:
                inds = np.array(list(set(inds).intersection(set(var_inds))))
            
            
            if slicing_coord == ['time']:
                return self.isel(time=inds, **new_kwargs)
            else:
                if len(inds) != self.nx():
                    return self.sel(inds=inds, **new_kwargs)

        # Check if we are selecting using lon/lat in cartesian or x/y in spherical. Then we must determine inds
        lon_lat_inverse_search = ('lon' in kwargs.keys() or 'lat' in kwargs.keys()) and self.core.is_projected()
        x_y_inverse_search = ('x' in kwargs.keys() or 'y' in kwargs.keys()) and not self.core.is_projected()

        if lon_lat_inverse_search or x_y_inverse_search:
            slice_inds_x, slice_inds_y = self._determine_gridded_slice_inds(x_slice, y_slice, "x", "y")
            
            if slice_inds_x is None or slice_inds_y is None:
                slice_inds_x, slice_inds_y = self._determine_gridded_slice_inds(lon_slice, lat_slice, "lon", "lat")
            
                

            if lon_slice is not None:
                del kwargs["lon"]
            if lat_slice is not None:
                del kwargs["lat"]
            if x_slice is not None:
                del kwargs["x"]
            if y_slice is not None:
                del kwargs["y"]

            data = self.isel(**{self.core.x_str:slice_inds_x, self.core.y_str: slice_inds_y})

            new_data = data.from_ds(
                data.ds().sel(**kwargs),
                data_vars=data.core.non_coord_objects(),
                keep_ds_names=True,
                name=(name or self.name),
            )

            if not new_data.core.is_projected():
                new_data.proj.set_utm(self.proj.utm())
            return new_data
                
        
        new_data = self.from_ds(
            self.ds().sel(**kwargs),
            data_vars=self.core.non_coord_objects(),
            keep_ds_names=True,
            name=(name or self.name),
        )
        if not new_data.core.is_projected():
            new_data.proj.set_utm(self.proj.utm())
        return new_data
    def isel(self, name: Optional[str] = None, **kwargs) -> "Skeleton":
        """Creates a new Skeleton instance by selecting subsets of the data using indices.

        This method enables subsetting of the Skeleton's data by specifying indices for 
        the desired dimensions or variables. It internally calls the xarray `.isel` 
        method on the underlying xarray Dataset to perform the selection. Additionally, 
        it supports slicing using variables with only one non-trivial dimension, based 
        on their indices.

        Args:
            **kwargs: Keyword arguments specifying the selection criteria. These can include:
                - Index-based slicing for dimensions (e.g., `time=[0, 1, 2]` to select the 
                first three time steps).
                - Variable-based slicing for variables with only one non-trivial dimension 
                (e.g., `temperature=[0, 4, 7]` to select specific indices of the variable 
                `temperature`).

        Returns:
            Skeleton: A new Skeleton instance containing only the selected subset of data.

        Notes:
            - Just like the `sel` method, this method supports variable-based slicing for 
            variables with only one non-trivial dimension. When multiple variables are 
            specified, their indices are combined by taking the intersection of indices 
            where the slicing criteria are met.
            - For non-gridded Skeletons, the method can handle slicing for dimensions like 
            `inds` by determining the appropriate indices first.
            - The method ensures that the resulting subset is returned as a new Skeleton 
            instance, preserving the structure and metadata of the original Skeleton.

        Examples:
            Selecting by indices for a specific dimension:
            >>> new_skeleton = skeleton.isel(time=[0, 1, 2])

            Selecting by indices for a variable with one dimension:
            >>> new_skeleton = skeleton.isel(temperature=[0, 4, 7])

            Combining index-based slicing for coordinates and variables:
            >>> new_skeleton = skeleton.isel(time=[0, 1, 2], temperature=[0, 4, 7])

            Selecting specific indices for non-gridded Skeletons:
            >>> new_skeleton = skeleton.isel(inds=[0, 3, 5])
        """
        ds = self.ds().isel(**kwargs)
        expandable_dims = ['x','y','lon','lat'] if self.is_gridded() else ['inds']
        
        for dim in expandable_dims:
            if dim not in ds.dims:
                ds=ds.expand_dims(dim)

        new_data = self.from_ds(
            ds,
            data_vars=self.core.non_coord_objects(),
            keep_ds_names=True,
            name=(name or self.name),
        )
        if not new_data.core.is_projected():
            new_data.proj.set_utm(self.proj.utm())
        return new_data

    def insert(self, name: str, data: np.ndarray, **kwargs) -> None:
        """Inserts a slice of data into the Skeleton.

        This method allows you to insert a subset of data into an existing variable in the Skeleton 
        based on the specified coordinate values. The data being inserted must match the shape of 
        the remaining dimensions of the target variable after slicing along the specified coordinates.

        Args:
            name (str): The name of the variable in the Skeleton where the data will be inserted.
            data (np.ndarray): The data slice to insert. The (non-trivial) shape of this data must match the 
                dimensions of the target variable determined by coordinate values (`**kwargs`).
            **kwargs: Keyword arguments specifying the coordinate values for the data slice. 
                These coordinate values are used to determine where in the variable the data 
                should be inserted. For example, for a variable with dimensions 
                (`time`, `inds`, `threshold`), you can specify values for `time` and `threshold`.

        Returns:
            None: This method modifies the Skeleton in place by inserting the data slice 
            into the specified variable.

        Notes:
            - The `**kwargs` must include coordinate values that uniquely identify the slice 
            in the target variable where the data will be inserted.
            - If a coordinate value is provided, its index within the corresponding dimension 
            is determined using `np.where`.
            - The method internally calls `ind_insert` to perform the actual insertion.

        Examples:
            Inserting a data slice into a variable with dimensions ('time', 'inds', 'threshold'):

            If a variable named `geodata` has dimensions ('time', 'inds', 'threshold') with shape (57, 10, 3), 
            and you have a data slice with `threshold=0.4` and `time='2023-11-08 12:00:00'`, having shape (10,), 
            you can insert this slice as follows:

            >>> skeleton.insert(
            >>>     name='geodata',
            >>>     data=data_slice,
            >>>     time='2023-11-08 12:00:00',
            >>>     threshold=0.4
            >>> )
        """
        coord_group = self.core.coord_group(name)
        dims = self.core.coords(coord_group)

        index_kwargs = {}
        for dim in dims:
            val = kwargs.get(dim)
            if val is not None:
                index_kwargs[dim] = np.where(self.get(dim) == val)[0][0]

        self.ind_insert(name=name, data=data, **index_kwargs)

    def ind_insert(self, name: str, data: np.ndarray, **kwargs) -> None:
        """Inserts a slice of data into the Skeleton using index-based coordinates.

        This method allows you to insert a subset of data into an existing variable in the Skeleton 
        using indices to specify the target location. The data being inserted must match the shape of 
        the remaining dimensions of the target variable after slicing along the specified indices.

        Args:
            name (str): The name of the variable in the Skeleton where the data will be inserted.
            data (np.ndarray): The data slice to insert. The (non-trivial) shape of this data must match the 
                dimensions of the target variable determined by coordinate values (`**kwargs`).
            **kwargs: Keyword arguments specifying the index values for the relevant dimensions 
                of the variable. For example, for a variable with dimensions 
                (`time`, `inds`, `threshold`), you can specify index values for `time` and `threshold`.

        Returns:
            None: This method modifies the Skeleton in place by inserting the data slice 
            into the specified variable.

        Notes:
            - The target variable (`name`) must already exist in the Skeleton.
            - The `**kwargs` must include index values (e.g., integers) that uniquely identify 
            the slice in the target variable where the data will be inserted.
            - This method assumes that the provided indices are valid and within the bounds of 
            the target variable's dimensions.
            - Unlike `insert`, this method uses direct indices instead of coordinate values.

        Examples:
            Inserting a data slice into a variable with dimensions ('time', 'inds', 'threshold'):

            If a variable named `geodata` has dimensions ('time', 'inds', 'threshold') with shape (57, 10, 3), 
            and you have a data slice for the first `threshold` and the first `time` (e.g., shape (10,)), 
            you can insert this slice as follows:

            >>> skeleton.ind_insert(
            >>>     name='geodata',
            >>>     data=data_slice,
            >>>     time=0,
            >>>     threshold=0
            >>> )

            Here, `time=0` and `threshold=0` specify the indices for the dimensions `time` and `threshold`.
        """

        coord_group = self.core.coord_group(name)
        dims = self.core.coords(coord_group)
        index_list = list(np.arange(len(dims)))
        
        wrong_dims = set(kwargs.keys()) - set(dims)
        if wrong_dims:
            raise KeyError(f"Variable {name} doesn't depend on coordinates {wrong_dims}")
        
        for n, dim in enumerate(dims):
            var = self.get(dim)
            if var is None:
                raise KeyError(f"No coordinate {dim} exists!")
            ind = kwargs.get(dim, slice(len(var)))
            index_list[n] = ind
        
        old_data = self.get(name, squeeze=False, strict=False).copy()
        N = len(old_data.shape)
        data_str = "old_data["
        for n in range(N):
            data_str += f"{index_list[n]},"
        data_str = data_str[:-1]
        data_str += "] = data"
        exec(data_str)
        self.set(name, old_data, allow_reshape=False)
        return

    def set_from_data(self, data: dict[MetaParameter, Union[np.ndarray, xr.DataArray, da.Array, float, int]],
                priority: str = 'components',
                wrt = None,
                verbose: Optional[bool] = None):
        """priority: str = 'components' (default) or 'magdir'"""
        

        vars_to_set = []
        data_to_set = {}



        for key in data.keys():
            if key.my_twin() is not None and key.projection_type() == 'lonlat': # E.g. gp.wind.EastWind
                if self.core.is_projected() and wrt not in ['lonlat', None]: # Trying to specify a rotation for EastWind
                    raise ProjectionError(f"Conflicting wrt = {wrt} when setting {key}, which is referenced to true north!")
                elif not self.core.is_projected() and wrt not in ['lonlat', None, 'crs']: # Trying to specify a rotation for EastWind, 'crs' is 'lonlat' is a spehreical grid, so that is ok
                    raise ProjectionError(f"Conflicting wrt = {wrt} when setting {key}, which is referenced to true north!")

        data = {key.cls: val for (key, val) in data.items()}

        if priority == 'components':
            unset_data_vars_list = [self.core.data_vars(), self.core.magnitudes() + self.core.directions()]
        elif priority == 'magdir':
            unset_data_vars_list = [self.core.magnitudes() + self.core.directions(), self.core.data_vars()]
        
        for unset_data_vars in unset_data_vars_list:
            # Find normal parameters directly
            for key in data.keys():
                name = find_parameter_straight_up(self.core, key, allowed_vars=unset_data_vars)
                if name is not None:
                    meta = self.core.meta_parameter(name)
                    if logger.is_verbose(verbose):
                        logger.log.info(f"{key} <> '{name}' ({meta}) in core")
                    vars_to_set.append(name)
                    data_to_set[name] = {key: data.get(key)}
                    unset_data_vars.remove(name)

            # Find opposite direction
            for key in data.keys():
                name = find_opposite_direction(self.core, key, allowed_vars=unset_data_vars)
                if name is not None:
                    meta = self.core.meta_parameter(name)
                    if logger.is_verbose(verbose):
                        logger.log.info(f"{key} <> '{name}' ({meta}) in core")
                    vars_to_set.append(name)
                    data_to_set[name] = {key: data.get(key)}
                    unset_data_vars.remove(name)
                        
            # Find period inverse
            for key in data.keys():
                name = find_period_inverse(self.core, key, allowed_vars=unset_data_vars)
                if name is not None:
                    meta = self.core.meta_parameter(name)
                    if logger.is_verbose(verbose):
                        logger.log.info(f"{key} <> '{name}' ({meta}) in core")
                    vars_to_set.append(name)
                    data_to_set[name] = {key: data.get(key)}
                    unset_data_vars.remove(name)

            # Find rotated component
            for key in data.keys():
                name = find_rotated_component(self.core, key, allowed_vars=unset_data_vars)
                if name is None:
                    continue

                meta = self.core.meta_parameter(name)
                if not self.core.is_projected():
                    if logger.is_verbose(verbose):
                        logger.log.info(f"{key} <> '{name}' ({meta}) in core")
                    vars_to_set.append(name)
                    data_to_set[name] = {key: data.get(key)}
                    unset_data_vars.remove(name)
                    continue

                twin_data = data.get(key.my_twin())
                if twin_data is None:
                    continue

                if logger.is_verbose(verbose):
                    logger.log.info(f"{key} <> '{name}' ({meta}) in core")
                
                vars_to_set.append(name)
                data_to_set[name] = {key: data.get(key), key.my_twin(): twin_data}
                unset_data_vars.remove(name)

        if not vars_to_set:
            raise UnknownVariableError(f"Cannot find any parameters in the Skeleton matching the data: {data}!")

        for var in vars_to_set:
            self.set_from(var, data_to_set.get(var), wrt=wrt, verbose=verbose)


    def set_from(self, name: Union[str, MetaParameter],
                 data: dict[MetaParameter, Union[np.ndarray, xr.DataArray, da.Array, float, int]],
                 wrt=None,
                 verbose: Optional[bool] = None
                 ):
        """Sets a given parameter from other type of data. Data is defined by MetaParameters and data is automatically recalculated.

        The variable in the class needs to be set using a MetaParameter as well.

        Example 1:

        Data 'dd' is defined using gp.wind.WindDir, which is direction from. Then these to are equivalent:

        skeleton.set('dd', 0)
        skeleton.set_from('dd', {gp.wind.WindDirTo: 180})

        Example 2:

        Data 'tp' is defined using gp.wave.Tp. Then these three are equivalent:

        skeleton.set('tp', 10)
        skeleton.set_from('tp', {gp.wave.Fp: 0.1})
        skeleton.set_from('tp', {gp.wave.Wp: 2*np.pi*0.1})


        Example 3:

        Data 'ff' is defined using gp.wind.Wind Then these three are equivalent:

        skeleton.set('ff', 5)
        skeleton.set_from('ff', {gp.wind.XWind: 3, gp.wind.YWind: 4})
        skeleton.set_from('ff', {gp.wind.EastWind: 3, gp.wind.NorthWind: 4})

        Note, that if 'ff' is set as a magnitude of gp.wind.XWind('u') and gp.wind.YWind('v'), then the above is equivalent to

        skeleton.set('u', 3)
        skeleton.set('v', 4)

        But 'set_from' above works regardless of how 'ff' is defined (over X/YWind, East/NorthWind, or as a magnitude or data variable)

        
        Example 4:

        Data 'u' is defined as the current component with respect to the grid, i.e. gp.ocean.XCurrent. Then these two are equivalent:

        data.set('u', 0.3, wrt='lonlat')
        data.set_from('u', {gp.ocean.EastCurrent: 0.3})

        Note, that if the grid is defined over lon-lat (meaning the CRS is WGS84), then all of the following are equivalent:

        data.set('u', 0.3)
        data.set('u', 0.3, wrt='lonlat')
        data.set_from('u', {gp.ocean.EastCurrent: 0.3})
        data.set_from('u', {gp.ocean.XCurrent: 0.3})

        Example 5:

        Data 'u' is defined as the wind component with respect to the grid, i.e. gp.wind.XCurrent. Then it can be set as:

        data.set_from('u', {gp.wind.Wind:10, gp.wind.WindDir: 180})

        Here the wind is always with respect to true north (as defined by the standard_name of the parameter).
        The component will automatically be roatated if the grid CRS is some other than WGS84
        """
        meta = self.core.meta_parameter(name)
        if meta is None:
            raise SkeletonError(f"Variable {name} needs to be defined in the class using a MetaParameter!")
        cls = meta.cls
        

        for key in data.keys():
            if key.my_twin() is not None and key.projection_type() == 'lonlat': # E.g. gp.wind.EastWind
                if self.core.is_projected() and wrt not in ['lonlat', None]: # Trying to specify a rotation for EastWind
                    raise ProjectionError(f"Conflicting wrt = {wrt} when setting {key}, which is referenced to true north!")
                elif not self.core.is_projected() and wrt not in ['lonlat', None, 'crs']: # Trying to specify a rotation for EastWind, 'crs' is 'lonlat' is a spehreical grid, so that is ok
                    raise ProjectionError(f"Conflicting wrt = {wrt} when setting {key}, which is referenced to true north!")
        
        # Check if the parameter is given trivially
        for key, val in data.items():
            if gp.is_same_class(meta, key):
                if logger.is_verbose(verbose):
                    logger.log.info(f"{key} (wrt={wrt}) >> '{name}' ({meta})")
                self.set(name, val, dir_type=key.dir_type(), wrt=wrt, verbose=verbose)
                return

        # Check direction/opposite direction
        if cls.i_am() in ['direction', 'opposite_direction']:
            for key, val in data.items():
                if key.cls == cls.opposite_direction():
                    if logger.is_verbose(verbose):
                        logger.log.info(f"{key} (wrt={wrt}) >> '{name}' ({meta}): '{key.i_am()}' -> '{cls.i_am()}' (flip 180 deg)")
                    self.set(name, val, dir_type=key.dir_type(), wrt=wrt, verbose=verbose)
                    return
        
        # Period/Frequency
        if cls.i_am() in ['period', 'frequency', 'angular_frequency']:
            for key, val in data.items():
                if key.find_me_in(cls.my_family().values(), return_first=True) is not None  and key.i_am() in ['period', 'frequency', 'angular_frequency']:
                    func = compute_funcs.get_compute_function_one_var(cls, key)
                    if logger.is_verbose(verbose):
                        logger.log.info(f"{key} >> '{name}' ({meta}): '{key.i_am()}' -> '{cls.i_am()}' ({func})")
                    self.set(name, func(val), verbose=verbose)
                    return

        # Components
        if cls.my_twin() is not None:
            
            rot = cls.rot().find_me_in(data.keys(), return_first=True)
            if rot is not None and not self.core.is_projected(): # XWind == EastWind if CRS is lonlat
                if logger.is_verbose(verbose):
                    logger.log.info(f"{rot} >> '{name}' ({meta})")
                self.set(name, data.get(rot), wrt=wrt, verbose=verbose)
            else:
                rot_twin = cls.my_twin().rot().find_me_in(data.keys(), return_first=True)
                if rot is not None and rot_twin is not None:
                    if rot.i_am() == 'x':
                        wrt = wrt or 'crs'
                    else:
                        if wrt not in ['lonlat', None]:
                            raise ProjectionError(f"Trying to give a projected CRS {wrt} with a lon-lat references variable {rot}!")
                        wrt = 'lonlat'
                    twin_name = self.core.find_twin_component(name)
                    self.set(twin_name, data.get(rot_twin), wrt=wrt, verbose=verbose) # Saves in buffer so rotation can be computed
                    if logger.is_verbose(verbose):
                        logger.log.info(f"{rot} (wrt={wrt}) >> '{name}' ({meta})")
                    self.set(name, data.get(rot), wrt=wrt, verbose=verbose, _write_buffer=False) # Only write this one and discard buffer after computation


            return
        raise ValueError(f"No matching parameter for {name} [{meta}] found in {data.keys()}!")

        
    def set(
        self,
        name: Union[str, MetaParameter],
        data: Union[np.ndarray, xr.DataArray, da.Array, float, int],
        dir_type: Optional[str] = None,
        wrt: Optional[Union[str, CRSValue]] = None, 
        coords: Optional[list[str]] = None,
        chunks: Optional[Union[tuple, str]] = None,
        allow_reshape: bool = True,
        allow_transpose: bool = False,
        fit_to_data: bool = False, 
        verbose: Optional[bool] = None,
        _write_buffer: bool = True,
    ) -> None:
        """Sets or updates the data for a variable in the Skeleton.

        This method allows you to set or update the data for a variable in the Skeleton 
        with flexible handling of reshaping, transposing, and directional conventions. 
        It supports data provided as NumPy arrays, xarray DataArrays, or dask arrays, 
        and offers options to reshape or adjust the data to fit the variable's dimensions.

        Args:
            name (Union[str, MetaParameter]): The name of the variable to set or update.
            data (Union[np.ndarray, xr.DataArray, da.Array]): The data to set for the variable. 
            dir_type (Optional[str], optional): Defines the directional convention of the data when setting 
                a directional variable. Can be one of:
                - `'from'`: Directions are interpreted as coming from the specified angle in degrees.
                - `'to'`: Directions are interpreted as pointing to the specified angle in degrees.
                - `'math'`: Directions follow standard mathematical conventions using radians.
                If `None`, it assumes the convention already associated with the variable's `dir_type`. 
                Defaults to None.
            wrt (Union[str, CRSValue], optional): Data rotated "With Respect To" (used for directions and components). 
                If specified, indicates the reference coordinate system frame for the data. Three possibilities:
                - `None` (default): Data assumed to be in the CRS of the CF convention set in the skeleton metadata
                - `'lonlat'/'crs'`: Data is rotated with respect to the longitude-latitude or coordinate system defined by the skeleton 'crs'.
                - `CRSValue`: Data is rotated with respect to the specified coordinate reference system. 
                    -- Can be given as e.g. a proj4 string, EPSG code, UTM tuple, or pyproj CRS object.
            coords (list[str], optional): A list of coordinate names (e.g., `['freq', 'inds']`) 
                specifying the order of the dimensions in the provided data. If provided, the data will 
                be reshaped accordingly. If `None`, the method attempts to infer the coordinates automatically. 
                Only non-trivial dimensions need to be identified.
                Defaults to None. 
            chunks (Union[tuple, str], optional): If specified, the data is converted to a dask array 
                with the given chunking strategy. If `dask-mode` is activated using `.dask.activate()`, any 
                NumPy array is automatically converted to a dask array. Defaults to None.
            allow_reshape (bool, optional): If `True`, allows reshaping of data by squeezing or expanding 
                trivial dimensions. For example:
                - `(10, 1, 10)` → `(10, 10)`
                - `(100,)` → `(100, 1)`
                Defaults to True.
            allow_transpose (bool, optional): If `True`, allows transposing of exactly two non-trivial 
                dimensions, if required. For example:
                - `(8, 3)` → `(3, 8)`
                - `(5, 1, 10)` → `(10, 1, 5)`
                Defaults to False.
            fit_to_data (bool, optional): If `True`, reshapes the data to fit the variable's dimensions 
                automatically. For example:
                - `(100,)` → `(10, 10)`
                Defaults to False.
            verbose (bool, optional): If `True`, enables output messages about any reshaping or adjustments 
                performed. Defaults to False.

        Returns:
            None: This method modifies the Skeleton in place by setting the data for the specified variable.

        Notes:
            - **Directional Convention (`dir_type`)**:
            When setting directional variables, the `dir_type` argument allows you to specify the 
            convention of the provided data. For example, if a variable `dirp` has a `dir_type='from'`, 
            the following are equivalent:
            1. `skeleton.set('dirp', 0)`
            2. `skeleton.set('dirp', 0, dir_type='from')`
            3. `skeleton.set('dirp', 180, dir_type='to')`
            - **Reshaping Logic**:
            1. If `coords` is provided, the data is reshaped assuming the dimensions are ordered as specified 
                in `coords`. Only non-trivial dimensions need to be identified, as othersa are squeezed/expanded.
            2. If `data` is a DataArray, the coordinates are inferred automatically.
            3. Trivial dimensions (e.g., dimensions of size 1) are automatically squeezed.
            4. If any trivial dimensions are missing from the data, they are expanded.
            - **Dask Handling**:
            - If `chunks` is specified, any NumPy array is converted to a dask array with the specified chunking.
            - If the provided data is already a dask array, it is used as-is without rechunking.

        Examples:
            Setting data for a variable with size (10,10) with reshaping:
            >>> skeleton.set('temperature', data=np.random.rand(10, 1, 10))

            Setting data for a directional variable with a specific convention:
            >>> skeleton.set('dirp', data=0, dir_type='from')

            Automatically reshaping data to fit variable variable with size (10,10):
            >>> skeleton.set('geodata', data=np.random.rand(100), fit_to_data=True)

            Reshaping data based on specified coordinates if data in skeleton is size (10,10) but defined over ['inds', 'freq']:
            >>> skeleton.set('geodata', data=np.random.rand(10, 10), coords=['freq', 'inds'])
        """
        if self.ds() is None:
            raise(MissingDatasetError)
        if not isinstance(name, str) and not gp.is_gp(name):
            raise TypeError(
                f"'name' must be of type 'str', or 'MetaParameter' not '{type(name).__name__}'!"
            )

        # Allows for setting using opposite direction variable
        if gp.is_gp(name):
            if dir_type is not None and dir_type != name.dir_type():
                raise DirTypeError(f"Conflicting dir_type='{dir_type}' when setting {name} that has a dir_type='{name.dir_type()}'!")
            self.set_from_data({name: data}, wrt=wrt, verbose=verbose)
            return
        _dir_type_consistency_check(name, self.core, dir_type)
        

        # Used to set metadata for the first time
        first_set = (
            name in self._ds_manager.empty_vars()
            or name in self._ds_manager.empty_masks()
        )
        data = dask_computations.atleast_1d(data)
        # Make constant array if given data has no shape
        # Return original data if it has shape
        data = self.dask.constant_array(data, self.shape(name), chunks=chunks)

        # If a DataArray is given, then read the dimensions from there if not explicitly provided in a keyword
        if isinstance(data, xr.DataArray):
            coords = coords or list(data.dims)
            data = data.data


        if not self.dask.is_active() and chunks is None:
            data = self.dask.undask_me(data)
        else:
            data = self.dask.dask_me(data, chunks=chunks)

        data = self._reshape_data(
            name,
            data,
            coords,
            verbose,
            allow_reshape,
            allow_transpose,
            fit_to_data, 
        )

        # Masks are stored as integers
        if name in self.core.masks("all"):
            data = data.astype(int)



        ## Beginning of setting of different types of variables (magnitudes, directions, components)
        if name in self.core.magnitudes("all"):
            self._set_magnitude(
                name=name,
                data=data,
                verbose=verbose,
            )
        elif name in self.core.directions("all"):
            # Use this method to set the data so we can request it in math dir_type as needed, even though we end up setting twice
            self._set_direction(
                name=name,
                data=data,
                dir_type=dir_type,
                wrt=wrt,
                verbose=verbose,
            )


        elif self.core.is_component(name):
            self._set_component(
                name=name,
                data=data,
                wrt=wrt,
                verbose=verbose,
                _write_buffer=_write_buffer
            )
        else:
            self._set_data(
                name=name,
                data=data,
                verbose=verbose,
                dir_type=dir_type,
                wrt=wrt,
            )

       
        if first_set:
            self.meta._metadata_to_ds(name)
            if self.core.get(name).coord_group in ['all', 'spatial', 'grid']:
                self.meta.append({'grid_mapping': 'crs'}, name)

        return

    def _set_magnitude(
        self,
        name: str,
        data: np.ndarray,
        verbose: bool,
    ) -> None:
        """Sets a magnitude variable.

        Calculates x- and y- components and sets them based on set connected direction.

        Data needs to be exactly right shape."""
        obj = self.core.get(name)
        x_component, y_component = obj.x, obj.y
        if obj.direction is None:
            raise SkeletonError(f"Cannot set a magnitude '{name}' that has no associated direction! Set componensts '{obj.x}' and '{obj.y}' separatesly, or modify class to have an associated direction.")
        dir_data = self.get(obj.direction.name, dir_type="math", strict=False, squeeze=False)

        s = dask_computations.sin(dir_data)
        c = dask_computations.cos(dir_data)
        ux = data * c
        uy = data * s
        if obj.direction.meta is not None:
            wrt = obj.direction.meta.projection_type()
        else:
            wrt = None
        projection_to_do = _determine_projection_to_do(x_component, self.core, wrt, self.proj.is_engineering()) # List of rotations/unrotation to perform
        ux, uy = self._apply_projection_to_do(x_component, ux, uy, projection_to_do, verbose, proj_type='set', twin=y_component)
        
        self._set_data(
            name=x_component,
            data=ux,
            verbose=verbose,
        )
        self._set_data(
            name=y_component,
            data=uy,
            verbose=verbose,
        )

    def _set_direction(
        self,
        name: str,
        data: np.ndarray,
        dir_type: str,
        wrt: Union[str, CRSValue, None],
        verbose: bool,
    ) -> None:
        """Sets a directeion variable.

        Calculates x- and y- components and sets them based on set connected magnitude.

        Data needs to be exactly right shape."""
        obj = self.core.get(name)
        x_component, y_component = obj.x, obj.y
        mag_data = self.get(obj.magnitude.name, squeeze=False, strict=False)

        dir_type = dir_type or obj.dir_type

        data = dir_conversions.convert_to_math_dir(data, dir_type)

        s = dask_computations.sin(data)
        c = dask_computations.cos(data)
        ux = mag_data * c
        uy = mag_data * s
        if obj.meta is not None:
            wrt = wrt or obj.meta.projection_type()
        projection_to_do = _determine_projection_to_do(x_component, self.core, wrt, self.proj.is_engineering()) # List of rotations/unrotation to perform
        ux, uy = self._apply_projection_to_do(x_component, ux, uy, projection_to_do, verbose, proj_type='set', twin=y_component)
        self._set_data(name=x_component, data=ux, verbose=verbose)
        self._set_data(name=y_component, data=uy, verbose=verbose)


    def _set_component(self, name:str, data: np.ndarray, wrt: Union[str, CRSValue, None], verbose: bool, _write_buffer: bool) -> None:
        projection_to_do = _determine_projection_to_do(name, self.core, wrt, self.proj.is_engineering()) # List of rotations/unrotation to perform
        twin = self.core.find_twin_component(name)

        
        # No reprojection needed. Go ahead and set data as is
        if not projection_to_do:
            if self._u_v_buffer.get(twin) is not None:
                raise ProjectionError(f"Setting a component {name} without projections while it's twin {twin} is buffered because of projections. Something is not consistent.")
            if logger.is_verbose(verbose):
                logger.log.info(f"Not rotating '{name}'")
            self._set_data(
                name=name,
                data=data,
                verbose=verbose,
            )
            return

        # If we need to reproject, the setting needs the twin component also (e.g. can't rotate and set x_wind if we don't have y_wind)
        twin_data, twin_wrt = self._u_v_buffer.get(twin, (None, None))


        if twin_data is None:
            self._u_v_buffer[name] = (data, wrt)
            if logger.is_verbose(verbose):
                logger.log.info(f"Buffering projected '{name}' data. Will be set when projected '{twin}' data is set.")
            return
        
        assert wrt == twin_wrt, f"Expected given 'wrt' ({wrt}) of '{name}' to match 'wrt' of buffered twin component '{twin}' ({twin_wrt})"
        if logger.is_verbose(verbose):
            logger.log.info(f"<< Getting '{twin}' data from buffer...")
        
        if self.core.is_component(name) == 'x':
            x_data = data
            y_data = twin_data
        else:
            x_data = twin_data
            y_data = data


        x_data, y_data = self._apply_projection_to_do(name, x_data, y_data, projection_to_do, verbose, proj_type='set', twin=twin)
        if self.core.is_component(name) == 'x':
            self._set_data(
                name=name,
                data=x_data,
                verbose=verbose,
            )
            if _write_buffer:
                if logger.is_verbose(verbose):
                    logger.log.info(f">> Writing '{twin}' data to class from buffer...")
                self._set_data(
                    name=twin,
                    data=y_data,
                    verbose=verbose,
                )
            else:
                if logger.is_verbose(verbose):
                    logger.log.info(f"NOT writing '{twin}' data to class from buffer...")
        else:
            if _write_buffer:
                if logger.is_verbose(verbose):
                    logger.log.info(f">> Writing '{twin}' data to class from buffer...")
                self._set_data(
                    name=twin,
                    data=x_data,
                    verbose=verbose,
                )
            else:
                if logger.is_verbose(verbose):
                    logger.log.info(f"NOT writing '{twin}' data to class from buffer...")
            self._set_data(
                name=name,
                data=y_data,
                verbose=verbose,
            )

        if logger.is_verbose(verbose):
            logger.log.info(f"Deleting '{twin}' data from buffer...")
        del self._u_v_buffer[twin]

    def _apply_projection_to_do(self, name, x_data, y_data, projection_to_do, verbose, proj_type: str, twin=None):
        """Applies a list of rotations/unrotations to components.
        If twin is not give, then we are just rotating components that was internally calculated for a directional variable."""
        if not projection_to_do:
            return x_data, y_data
        lon, lat = self.lonlat()
        if proj_type == 'get':
            projection_to_do.reverse()
        for proj_tuple in projection_to_do:
            if proj_type == 'get': # Were determined for setting data, so flip order if getting data
                proj = (proj_tuple[1], proj_tuple[0])
            else:
                proj = proj_tuple
            if proj[0] == 'lonlat': # We need to rotate
                if proj[1] == 'crs':
                    target_crs = self.proj.crs()
                else:
                    target_crs = self.proj.to_crs(proj[1])
                if logger.is_verbose(verbose):
                    if twin is not None:
                        logger.log.info(f"Rotating '{name}' and '{twin}' data ('lonlat' -> '{target_crs}')...")
                    else:
                        logger.log.info(f"Rotating '{name}' data ('lonlat' -> '{target_crs}')...")
                x_data, y_data = self.proj._rotate_u_v(x_data, y_data, lon=lon, lat=lat, grid_shape=self.size('spatial'), target_crs=target_crs)
            else: # We need to unrotate
                if proj[0] == 'crs':
                    source_crs = self.proj.crs()
                else:
                    source_crs = self.proj.to_crs(proj[0])
                
                if logger.is_verbose(verbose):
                    if twin is not None:
                        logger.log.info(f"Unrotating '{name}' and '{twin}' data ('{source_crs}' -> 'lonlat')...")
                    else:
                        logger.log.info(f"Unrotating '{name}' data ('{source_crs}' -> 'lonlat')...")
                x_data, y_data = self.proj._unrotate_u_v(x_data, y_data, lon=lon, lat=lat, grid_shape=self.size('spatial'), source_crs=source_crs)
        return x_data, y_data


    def _set_data(
        self,
        name: str,
        data: np.ndarray,
        verbose: bool,
        dir_type: str = None,
        wrt: Union[str, CRSValue, None] = None,

    ) -> None:
        """Sets a data variable to the underlying dataset.

        Data needs to be exactly right shape.

        Triggers setting metadata of the variable and possible connected masks."""
        set_dir_type = self.core.get_dir_type(name)
        dir_type = dir_type or set_dir_type

        data = dir_conversions.convert(data, in_type=dir_type, out_type=set_dir_type)
        if logger.is_verbose(verbose):
            logger.log.info(f">> Setting data for '{name}'")
        self._ds_manager.set(data=data, name=name)
        
        self.meta._metadata_to_ds(name)
        self._trigger_masks(name, data)
        
        projection_to_do = _determine_projection_to_do(name, self.core, wrt, self.proj.is_engineering()) # List of rotations/unrotation to perform
        
        if projection_to_do:
            data = self.get(name, dir_type='math', data_array=True, squeeze=False)    
            x_data = dask_computations.cos(data)
            y_data = dask_computations.sin(data)
            
            x_data, y_data = self._apply_projection_to_do(name, x_data, y_data, projection_to_do, verbose, proj_type='set')
            data = dir_conversions.compute_math_direction(x_data, y_data)

            self._set_data(
                name=name,
                data=data,
                dir_type="math",
                verbose=False,
                )


    def _trigger_masks(self, name: str, data: Union[np.ndarray, xr.DataArray]) -> None:
        """Set any masks that are triggered by setting a specific data variable
        E.g. Set new 'land_mask' when 'topo' is set."""
        for mask in self.core._triggers(name):

            if mask.range_inclusive[0]:
                low_mask = data >= mask.valid_range[0]
            else:
                low_mask = data > mask.valid_range[0]

            if mask.range_inclusive[1]:
                high_mask = data <= mask.valid_range[1]
            else:
                high_mask = data < mask.valid_range[1]

            mask_array = np.logical_and(low_mask, high_mask)
            self.set(mask.name, mask_array)

    def _reshape_data(
        self,
        name: str,
        data: np.ndarray,
        coords: list[str],
        verbose: bool,
        allow_reshape: bool,
        allow_transpose: bool,
        fit_to_data: bool, 
    ) -> np.ndarray:
        """Reshapes the data using the following logic:

        allow_reshape [True]: Allow squeezing out trivial dimensions.
        allow_transpose [False]: Allow trying to transpose exactly two non-trivial dimensions

        Otherwise, data is assumed to be in the right dimension, but can also be reshaped:

        1) If 'coords' (e.g. ['freq',' inds']) is given, then data is reshaped assuming data is in that order.
        2) If data is a DataArray, then 'coords' is set using the information in the DataArray.
        3) If data has any trivial dimensions, then those are squeezed.

        NB! For 1), only non-trivial dimensions need to be identified

        verbose [False]: If `True`, outputs what reshaping is being performed.

        If data cannot be reshaped, a DataWrongDimensionError is raised.
        """
        reshape_manager = ReshapeManager()
        coord_type = self.core.coord_group(name)

        # Do explicit reshape if coordinates of the provided data is given
        if coords is not None:
            # Some dimensions of the provided data might not exist in the Skeleton
            # If they are trivial then they don't matter, so squeeze them out
           
            if len(coords) == len(data.shape):
                squeezed_coords = [ c for n, c in enumerate(coords) if data.shape[n] > 1 ]
            else: # Assuming only non-trivial coords are given
                numer_of_non_trivial_dims = sum([True for n in data.shape if n>1])
                number_of_non_trivial_coords = len(coords)
                if numer_of_non_trivial_dims != len(self.coord_squeeze(coords)):
                    raise DataWrongDimensionError(numer_of_non_trivial_dims, number_of_non_trivial_coords)

                if not set(coords).issubset(set(self.core.coords(coord_type))):
                    raise UnknownCoordinateError(f"Some of the provided coordinates are unknown: {coords}")
                squeezed_coords = self.coord_squeeze(coords)                
                
                #if set(coords) == set(self.coord_squeeze(self.core.coords(coord_type))):
                #    squeezed_coords = coords
                #elif set(coords) == set(self.core.coords(coord_type)):
                #    squeezed_coords = coords
                #else:
                    
            
            data = reshape_manager.explicit_reshape(
                data.squeeze(),
                data_coords=squeezed_coords,
                expected_coords=self.core.coords(coord_type),
                verbose=verbose,
            )

            # Unsqueeze the data before setting to get back trivial dimensions
            data = reshape_manager.unsqueeze(data, expected_shape=self.size(coord_type))

        # Try to set the data
        if data is None:
            raise DataWrongDimensionError(self.shape(name), len(coords))
        if data.shape != self.shape(name):
            # If we are here then the data could not be set, but we are allowed to try to reshape
            if logger.is_verbose(verbose):
                logger.log.info(f"Size of {name} does not match size of {type(self).__name__}...")
            # Save this for messages
            original_data_shape = data.shape

            if fit_to_data:
                data = reshape_manager.fit_to_shape(
                    data, wanted_shape=self.size(coord_type)
                )

            if allow_transpose:
                data = reshape_manager.transpose_2d(
                    data, expected_squeezed_shape=self.size(coord_type, squeeze=True)
                )
            if allow_reshape:
                data = reshape_manager.unsqueeze(
                    data, expected_shape=self.size(coord_type)
                )
            

            
            if data is None or (data.shape != self.shape(name)):
                raise DataWrongDimensionError(
                    original_data_shape, self.shape(name)
                )  # Reshapes have failed or were not tried

            if logger.is_verbose(verbose):
                logger.log.info(f"Reshaping data {original_data_shape} -> {data.shape}...")
        return data

    def _get_from_gp(self, name: MetaParameter, wrt=None, verbose= None ):
        """Gets data using a MetaParameter"""
        if not gp.is_gp(name):
            raise SkeletonError(f"Variable {name} needs to be defined in the class using a MetaParameter!")

        if name.my_twin() is not None and name.projection_type() == 'lonlat': # E.g. gp.wind.EastWind
            if self.core.is_projected() and wrt not in ['lonlat', None]: # Trying to specify a rotation for EastWind
                raise ProjectionError(f"Conflicting wrt = {wrt} when setting {name}, which is referenced to true north!")
            elif not self.core.is_projected() and wrt not in ['lonlat', None, 'crs']: # Trying to specify a rotation for EastWind, 'crs' is 'lonlat' is a spehreical grid, so that is ok
                raise ProjectionError(f"Conflicting wrt = {wrt} when setting {name}, which is referenced to true north!")

        
        name_str = find_parameter_straight_up(self.core, name, allowed_vars=self.core.all_objects())
        if name_str is not None:
            if logger.is_verbose(verbose):
                logger.log.info(f"'{name_str}' ({self.core.meta_parameter(name_str)}) >> {name} (wrt={wrt})")
            val = self.get(name_str, wrt=wrt, verbose=verbose)
            return val

        name_str = find_opposite_direction(self.core, name, allowed_vars=self.core.all_objects())
        if name_str is not None:
            if logger.is_verbose(verbose):
                logger.log.info(f"'{name_str}' ({self.core.meta_parameter(name_str)}) >> {name} (flip 180 deg)")
            val = self.get(name_str, wrt=wrt, dir_type=name.dir_type(), verbose=verbose)
            return val

        name_str = find_period_inverse(self.core, name, allowed_vars=self.core.all_objects())
        if name_str is not None:
            func = compute_funcs.get_compute_function_one_var(name, self.core.meta_parameter(name_str))
            if logger.is_verbose(verbose):
                logger.log.info(f"'{name_str}' ({self.core.meta_parameter(name_str)}) >> {name} ({func})")
            val = self.get(name_str, verbose=verbose)
            
            return func(val)

        name_str = find_rotated_component(self.core, name, allowed_vars=self.core.all_objects())
        if name_str is not None:
            if name.i_am() == 'x':
                wrt = wrt or 'crs'
            else:
                if wrt not in ['lonlat', None]:
                    raise ProjectionError(f"Trying to give a projected CRS {wrt} with a lon-lat references variable {name}!")
                wrt = 'lonlat'
            if logger.is_verbose(verbose):
                logger.log.info(f"'{name_str}' ({self.core.meta_parameter(name_str)}) >> {name} (wrt={wrt})")
            val = self.get(name_str, wrt=wrt, verbose=verbose)
            return val

        raise UnknownVariableError(f"Cannot find any data matching {name} in the Skeleton!")

    def get(
        self,
        name: str,
        strict: bool = True,
        empty: bool = False,
        data_array: bool = False,
        dir_type: Optional[str] = None,
        wrt: Optional[Union[str, CRSValue]] = None, 
        squeeze: bool = True,
        dask: Optional[bool] = None,
        verbose: bool=None,
        **kwargs,
    ) -> Union[np.ndarray, xr.DataArray, da.Array]:
        """Retrieves a mask or data variable as an array.

        This method retrieves the data for a specified variable from the Skeleton instance, 
        with options to control the data format, dimensionality, and projection. The returned 
        data can be a NumPy array, xarray DataArray, or dask array, depending on the input 
        arguments.

        Args:
            name (str): The name of the variable to retrieve.
            strict (bool, optional): If `True`, returns `None` if the data is not set. 
                If `False`, returns an empty array (i.e. filled with default values) if the variable is unset. 
                Defaults to False.
            empty (bool, optional): If `True`, returns an array filled with default values, 
                even if the variable is already set. Defaults to False.
            data_array (bool, optional): If `True`, returns the data as an xarray DataArray. 
                If `False`, returns the data as a NumPy or dask array. Defaults to False.
            dir_type (Optional[str], optional): Defines the directional convention of the 
                returned data if the variable is directional. Can be one of:
                - `'from'`: Directions are interpreted as coming from the specified angle in degrees.
                - `'to'`: Directions are interpreted as pointing to the specified angle in degrees.
                - `'math'`: Directions follow standard mathematical conventions in readians.
                If `None`, it gives data in the convention already associated with the variable's `dir_type`. 
                Defaults to None.
            wrt (Union[str, CRSValue], optional): Request data rotated "With Respect To" (used for directions and components). 
                If specified, indicates the reference coordinate system frame for the data. Three possibilities:
                - `None` (default): Data assumed to be in the CRS of the CF convention set in the skeleton metadata
                - `'lonlat'/'crs'`: Data is rotated with respect to the longitude-latitude or coordinate system defined by the skeleton 'crs'.
                - `CRSValue`: Data is rotated with respect to the specified coordinate reference system. 
                    -- Can be given as e.g. a proj4 string, EPSG code, UTM tuple, or pyproj CRS object.
            squeeze (bool, optional): If `True`, removes trivial dimensions (e.g., dimensions 
                of size 1) but ensures that the result is at least a 1D array. Defaults to True.
            dask (Optional[bool], optional): Determines the type of array to return:
                - `True`: Returns a dask array.
                - `False`: Returns a NumPy array.
                - `None`: Uses the Skeleton's current dask mode. Defaults to None.
            verbose (bool, optional): If `True`, provides detailed output during the process. If `None`, falls back to the global verbosity setting. Defaults to the global setting, which is `False` unless explicitly changed.
            **kwargs: Additional arguments for filtering or subsetting the data.

        Returns:
            Union[np.ndarray, xr.DataArray]: The requested variable as either a NumPy array, 
            dask array, or xarray DataArray, depending on the input arguments.

        Notes:
            - **Directional Convention (`dir_type`)**: When retrieving directional variables, 
            the `dir_type` argument allows you to specify the desired convention of the 
            returned data. For example:
            1. If a variable `dirp` has a `dir_type='from'`, and a value of 0:
                - `skeleton.get('dirp', dir_type='from')` → Returns 0 degrees.
                - `skeleton.get('dirp', dir_type='to')` → Returns 180 degrees.
            - **Squeezing Dimensions**: If `squeeze=True`, trivial dimensions (size 1) are removed, 
            but the result will always be at least 1D. Spatial coordinates (e.g., `lon/lat` or `x/y`) 
            are never squeezed away unless a non-trivial coordinate is present.

            Examples:
                - If `data` has shape `(10, 10, 1)`, the result is `(10, 10)`.
                - If `data` is gridded has shape `[1, 2, 1]`, the result is `(2,)` (non-trivial spatial coordinate preserved).
                - If `data` is gridded on one point and has shape `(1, 1)`, the result is `(1, 1)` 
                (spatial coordinates are preserved).
                - If `data` is not gridded on one point and has shape `(1,)`, the result is `(1,)`.
                - If `data` is gridded on one point with a `time` dimension having two time stamps 
                (e.g., `time` and `lon/lat`), and the data has shape `(2, 1, 1)`, the result is `(2,)` (no spatial coordinate preserved).
                - If `data` is not gridded on one point with a `time` dimension having two time 
                stamps (e.g., `time` only), and the data has shape `(2, 1)`, the result is `(2,)` (no spatial coordinate preserved).
            - **Handling Unset Variables**:
            - If `strict=True` (default) and the variable is unset, the method returns `None`.
            - If `strict=False` and the variable is unset, an empty array is returned.
            - **Dask Mode**:
            - If `dask=True`, the method ensures the returned data is a dask array.
            - If `dask=False`, the method ensures the returned data is a NumPy array.
            - If `dask=None`, the method uses the Skeleton's current dask mode.

        Examples:
            Retrieving a variable as a NumPy array:
            >>> data = skeleton.get('temperature')

            Retrieving a variable as an xarray DataArray:
            >>> data = skeleton.get('temperature', data_array=True)

            Retrieving a directional variable with a specific convention:
            >>> dir_data = skeleton.get('dirp', dir_type='to')

            Retrieving data with trivial dimensions squeezed are not squeezed:
            >>> data = skeleton.get('temperature', squeeze=False)

            Retrieving projected data:
            >>> projected_data = skeleton.get('wind', projected=True)

            Handling unset variables:
            >>> data = skeleton.get('unknown_var', strict=True)  # Returns None if not set
            >>> data = skeleton.get('unknown_var', strict=False)  # Returns an array filled with default values

        """
        if self.ds() is None:
            raise MissingDatasetError

        if not isinstance(name, str) and not gp.is_gp(name):
            raise TypeError(
                f"'name' must be of type 'str', or 'MetaParameter' not '{type(name).__name__}'!"
            )

        if gp.is_gp(name):
            if dir_type is not None and dir_type != name.dir_type():
                raise DirTypeError(f"Conflicting dir_type='{dir_type}' when getting {name} that has a dir_type='{name.dir_type()}'!")
            val = self._get_from_gp(name, wrt=wrt, verbose=verbose)
            return val
            #name = _find_variable_in_core(name, self.core, verbose)

        if name == "x":
            return self.x(strict=strict, **kwargs)
        elif name == "y":
            return self.y(strict=strict, **kwargs)
        elif name == "lon":
            return self.lon(strict=strict, **kwargs)
        elif name == "lat":
            return self.lat(strict=strict, **kwargs)

        if name not in self.core.all_objects() and name not in self.core.mask_points():
            return None

        _dir_type_consistency_check(name, self.core, dir_type)
        if name in self.core.magnitudes("all"):
            data = self._get_magnitude(
                name=name,
                strict=strict,
                empty=empty,
                verbose=verbose,
                **kwargs,
            )
        elif name in self.core.directions("all"):
            data = self._get_direction(
                name=name,
                strict=strict,
                dir_type=dir_type,
                empty=empty,
                wrt=wrt,
                verbose=verbose,
                **kwargs,
            )
        elif name in self.core.mask_points("all"):
            lon, lat = eval(f"self.{name}(strict=strict, **kwargs)")
            return lon, lat
        elif name in self.core.masks():
            mask_is_secondary = not self.core._mask_is_primary(name)
            if mask_is_secondary:
                primary_name = self.core._find_primary_mask(name)
            else:
                primary_name = name
            data = self._get_data(
                name=primary_name,
                strict=strict,
                dir_type=dir_type,
                wrt=wrt,
                empty=empty,
                verbose=verbose,
                **kwargs,
            )
            if mask_is_secondary and data is not None:
                data = np.logical_not(data).astype(int)

        else:
            data = self._get_data(
                name=name,
                strict=strict,
                dir_type=dir_type,
                wrt=wrt,
                empty=empty,
                verbose=verbose,
                **kwargs,
            )


        if not isinstance(data, xr.DataArray):
            return None

        # The coordinates are never given as dask arrays
        if name in self.core.coords("all"):
            dask = False

        if name in self.core.masks("all"):
            data = data.astype(bool)

        if squeeze:
            data = self._smart_squeeze(name, data)
        # Use dask mode default if not explicitly overridden

        if dask is None:  # Use DaskManger defaults
            if self.dask.is_active():
                data = self.dask.dask_me(data)
            elif self.dask.data_is_dask(
                data
            ):  # Don't comput array since not explicitly requested
                pass
            else:
                data = self.dask.undask_me(data)
        elif dask:  # Force dask array even if dask-mode deactivated
            data = self.dask.dask_me(data, force=True)
        elif not dask:
            data = self.dask.undask_me(data)

        if not data_array:
            data = data.data
            if name == "time":
                data = pd.to_datetime(data)
        else:
            # If we have e.g. x_wind and have unrotated it, we need to update the metadata
            metaparam = self.core.get(name).meta
            if metaparam is not None:
                projection_to_do = _determine_projection_to_do(name, self.core, wrt, self.proj.is_engineering())
                if projection_to_do and (metaparam.i_am() in ['x', 'y', 'east', 'north'] or metaparam.dir_type() is not None):
                    projection_to_do = projection_to_do[0]
                    #The ordering is for 'setting', so first element is what we end up with when 'getting'
                    if projection_to_do[0] == 'lonlat' and metaparam.projection_type() == 'xy':
                        if metaparam.i_am() == 'x':
                            new_meta = metaparam.my_family().get('east').meta_dict()
                        elif metaparam.i_am() == 'y':
                            new_meta = metaparam.my_family().get('north').meta_dict()
                        elif metaparam.dir_type() is not None:
                            new_meta = metaparam.meta_dict()
                        data =data.assign_attrs(new_meta)
                        data.attrs['grid_mapping'] = 'crs'
                    elif projection_to_do[0] != 'lonlat' and metaparam.projection_type() == 'lonlat':
                        if metaparam.i_am() == 'east':
                            new_meta = metaparam.my_family().get('x').meta_dict()
                        elif metaparam.i_am() == 'north':
                            new_meta = metaparam.my_family().get('y').meta_dict()
                        elif metaparam.dir_type() is not None:
                            new_meta = metaparam.meta_dict()
                            new_meta['comment'] = 'Values have been rotated and are no longer with respect to lon-lat'
                        data = data.assign_attrs(new_meta)
                        data.attrs['grid_mapping'] = 'crs'
                if not data.attrs:
                    data = data.assign_attrs(metaparam.meta_dict()) # Might have been lost in calculations
                    data.attrs['grid_mapping'] = 'crs'
    
        return data

    def _get_direction(
        self,
        name: str,
        strict: bool,
        empty: bool,
        dir_type: str,
        wrt: Union[str, CRSValue],
        verbose: bool,
        **kwargs,
    ) -> xr.DataArray:
        if logger.is_verbose(verbose):
            logger.log.info(f"<< Getting direction '{name}'...")
        x_name = self.core.get(name).x
        y_name = self.core.get(name).y
        if logger.is_verbose(verbose):
            logger.log.info(f"Reading ('{x_name}', '{y_name}')...")
        x_data = self._ds_manager.get(
            x_name,
            empty=empty,
            strict=strict,
            **kwargs,
        )
        y_data = self._ds_manager.get(
            y_name,
            empty=empty,
            strict=strict,
            **kwargs,
        )

        if x_data is None or y_data is None:
            return None

        if not self.dask.is_active() and (
            empty or self._ds_manager.get(self.core.get(name).y, strict=True) is None
        ):
            y_data = self.dask.undask_me(y_data)
        if not self.dask.is_active() and (
            empty or self._ds_manager.get(self.core.get(name).x, strict=True) is None
        ):
            x_data = self.dask.undask_me(x_data)
        if self.core.get(name).meta is not None:
            wrt = wrt or self.core.get(name).meta.projection_type()

        projection_to_do = _determine_projection_to_do(x_name, self.core, wrt, self.proj.is_engineering()) # List of rotations/unrotation to perform
        x_data, y_data = self._apply_projection_to_do(x_name, x_data, y_data, projection_to_do, verbose, proj_type='get', twin=y_name)

        if logger.is_verbose(verbose):
            logger.log.info(f"Calculating direction from components...")
        dir_type = dir_type or self.core.get(name).dir_type
        data = dir_conversions.compute_math_direction(x_data, y_data)
        data = dir_conversions.convert_from_math_dir(data, dir_type=dir_type)
        data = data.assign_attrs(self.meta.get(name))

        return data

    def _get_magnitude(
        self,
        name: str,
        strict: bool,
        empty: bool,
        verbose: bool,
        **kwargs,
    ) -> xr.DataArray:
        if logger.is_verbose(verbose):
            logger.log.info(f"<< Getting magnitude '{name}'...")

        x_name = self.core.get(name).x
        y_name = self.core.get(name).y
        if logger.is_verbose(verbose):
            logger.log.info(f"Reading ('{x_name}', '{y_name}')...")
        x_data = self._ds_manager.get(
            x_name,
            empty=empty,
            strict=strict,
            **kwargs,
        )
        y_data = self._ds_manager.get(
            y_name,
            empty=empty,
            strict=strict,
            **kwargs,
        )

        if x_data is None or y_data is None:
            return None

        if not self.dask.is_active() and (
            empty or self._ds_manager.get(self.core.get(name).y, strict=True) is None
        ):
            y_data = self.dask.undask_me(y_data)
        if not self.dask.is_active() and (
            empty or self._ds_manager.get(self.core.get(name).x, strict=True) is None
        ):
            x_data = self.dask.undask_me(x_data)
        if logger.is_verbose(verbose):
            logger.log.info(f"Calculating magnitude from components...")
        data = dir_conversions.compute_magnitude(x_data, y_data)
        data = data.assign_attrs(self.meta.get(name))

        return data

    def _get_data(
        self,
        name: str,
        strict: bool,
        empty: bool,
        dir_type: str,
        wrt: str,
        verbose: bool,
        **kwargs,
    ) -> xr.DataArray:
        data = self._ds_manager.get(name, empty=empty, strict=strict, **kwargs)
        if logger.is_verbose(verbose):
            logger.log.info(f"<< Getting data variable '{name}'...")

        if not self.dask.is_active() and (
            empty or self._ds_manager.get(name, strict=True) is None
        ):
            data = self.dask.undask_me(data)

        if data is None:
            return None

        set_dir_type = self.core.get_dir_type(name)
        dir_type = dir_type or set_dir_type
        
        projection_to_do = _determine_projection_to_do(name, self.core, wrt, self.proj.is_engineering()) # List of rotations/unrotation to perform

        if not projection_to_do:
            if dir_type is not None and set_dir_type != dir_type:
                if logger.is_verbose(verbose):
                    logger.log.info(f"Converting '{set_dir_type}' -> '{dir_type}'...")
            return dir_conversions.convert(data, in_type=set_dir_type, out_type=dir_type)
        
        if self.core.get_dir_type(name) is not None: # Directional variable
            if logger.is_verbose(verbose):
                logger.log.info(f"Converting '{set_dir_type}' -> 'math'...")
            data = dir_conversions.convert(data, in_type=set_dir_type, out_type='math')
            x_data = dask_computations.cos(data)
            y_data = dask_computations.sin(data)

            x_data, y_data = self._apply_projection_to_do(name, x_data, y_data, projection_to_do, verbose, proj_type='get')
            data = dir_conversions.compute_math_direction(x_data, y_data)
            if logger.is_verbose(verbose):
                logger.log.info(f"Converting 'math' -> '{dir_type}'...")
            data = dir_conversions.convert(data, in_type='math', out_type=dir_type)
        else: # Component
            twin_name = self.core.find_twin_component(name)
            twin_data = self._get_data(
                name=twin_name,
                strict=strict,
                dir_type=dir_type,
                wrt=None,
                empty=empty,
                verbose=verbose,
                **kwargs,
            )
            my_param = self.core.meta_parameter(name)
            twin_param = self.core.meta_parameter(twin_name)
            if twin_param is None:
                raise ProjectionError(f"Cannot find orthogonal component to '{name}'!")

            if my_param.i_am() in ['x','east']:
                x_data = data
                y_data = twin_data
            else:
                x_data = twin_data
                y_data = data

            x_data, y_data = self._apply_projection_to_do(name, x_data, y_data, projection_to_do, verbose, proj_type='get')

            if my_param.i_am() in ['x','east']:
                data = x_data
            else:
                data = y_data
   
        return data

    def _smart_squeeze(self, name: str, data: xr.DataArray) -> xr.DataArray:
        """Squeezes the data but takes care that one dimension is kept.

        Spatial dims are not generally protected, but if the results is a 0-dim,
        then 'inds' or 'lon'&'lat' or 'x'&'y' is kept."""
        dims_to_drop = [
            dim
            for dim in self.core.coords("all")
            if (dim in data.dims and len(data[dim].values) == 1)
        ]
        
        # If it looks like we are dropping all coords, then save the spatial ones
        if set(dims_to_drop) == set(data.coords):
            dims_to_drop = list(
                set(dims_to_drop) - set(self.core.coords('spatial')) - set([name])
            )

        if dims_to_drop:
            data = data.squeeze(dim=dims_to_drop, drop=True)

        return data

    def coord_squeeze(self, coords: list[str]) -> list[str]:
        """Smartly squeezes a list of coordinates by removing trivial dimensions.

        This method processes a list of coordinates and applies the following rules 
        to "squeeze" the list based on the lengths of the associated data dimensions:

        Rules:
            1) If the input coordinate list is empty, an empty list is returned.
            2) If the input list contains only one coordinate, it is returned as-is.
            3) Coordinates corresponding to trivial dimensions (length 1) are removed.
            If this results in a non-empty list, the remaining coordinates are returned.
            4) If all coordinates are trivial and the resulting list would be empty, the 
            method returns a single default spatial coordinate, based on these priorities:
                - `'inds'`
                - `'lat'` or `'y'` (latitude or y-coordinate)
                - `'lon'` or `'x'` (longitude or x-coordinate)

        Args:
            coords (list[str]): A list of coordinate names to be squeezed.

        Returns:
            list[str]: A squeezed list of coordinates, based on the rules above.

        Notes:
            - A "trivial" coordinate is defined as a coordinate whose associated data 
            has a length of 1.
            - If the list contains spatial coordinates (`inds`, `lat`, `y`, `lon`, or `x`), 
            the method ensures that at least one spatial coordinate is returned, even 
            if all are trivial.
            - The method prioritizes spatial coordinates in the following order:
            `'inds' > 'lat' > 'y' > 'lon' > 'x'`.

        Examples:
            Input list is empty:
            >>> skeleton.coord_squeeze([])
            []

            Input list contains one coordinate:
            >>> skeleton.coord_squeeze(['time'])
            ['time']

            Input list contains trivial coordinates:
            >>> skeleton.coord_squeeze(['time', 'lat', 'lon'])
            ['lat', 'lon']  # Removes 'time' if it is trivial.

            Input list contains only trivial coordinates:
            >>> skeleton.coord_squeeze(['time', 'inds'])
            ['inds']  # Returns 'inds' as the default spatial coordinate.

            Input list contains only spatial coordinates:
            >>> skeleton.coord_squeeze(['x', 'y'])
            ['y']  # Returns 'y' as the primary spatial coordinate.
        """
        if not coords or len(coords) == 1:
            return coords

        long_coords = [c for c in coords if len(self.get(c)) > 1]

        if long_coords:
            return long_coords

        present_spatial_coords = set(coords).intersection(self.core.coords("spatial"))
        if not present_spatial_coords:
            return []

        if "inds" in present_spatial_coords:
            return ["inds"]
        if "lat" in present_spatial_coords:
            return ["lat"]
        if "y" in present_spatial_coords:
            return ["y"]
        if "lon" in present_spatial_coords:
            return ["lon"]
        if "x" in present_spatial_coords:
            return ["x"]

    def to_netcdf(self, filename: str, compile: bool = False, wrt: Optional[str] = None, **kwargs):
        """Writes the underlying data to a netcdf file.

        This method provides access to the underlying xarray Dataset associated with 
        the Skeleton. It can optionally add computed magnitudes and directions or 
        rotate directional data to align with the set coordinate reference system (CRS).

        Args:
            compile (bool, optional): If `True`, adds computed magnitudes and directional 
                variables to the Dataset. Note that this operation performs a deep copy 
                of the data and may be computationally expensive. Defaults to False.
            wrt (str, optional): If specified, rotates directional variables to align 
                with the set CRS (e.g., UTM or rotated pole) with respect to the given 
                coordinate system. Defaults to str.


        Notes:
            - If `compile=True`, the method computes and adds magnitudes and directions 
            to the Dataset.
            - If `wrt` is specified, the method applies rotation to directional variables 
            (e.g., wind directions) based on the set CRS with respect to the given coordinate system."""
        if self.ds() is None:
            raise SkeletonError(f"Can't write a netcdf file since there is no data!")

        self.ds(compile=compile, wrt=wrt).to_netcdf(filename, **kwargs)

    def _to_pos_sp(self, filename, proj, var):
            if proj is None:
                x, y = self.xy(native=True)
            elif proj == 'xy':
                x, y = self.xy()
            elif proj == 'lonlat':
                x, y = self.lonlat()
            data = self.get(var).ravel()

            with open(filename,'w') as f:
                f.write(f'View "{var}"'+ ' {\n')
                for x,y,h in zip(x,y,data):
                    if np.isnan(h):
                        continue
                    f.write(f"SP({x}, {y}, 0)"+"{" + f"{h}" + "};\n")

                f.write("};\n")
    def _to_pos_sq(self, filename, proj, var):
        xvec,yvec = self.x(native=True), self.y(native=True)
        with open(filename, "w") as f:
            f.write(f'View "{var}"'+' {\n')
            for i in range(self.size('spatial')[0] - 1):
                data = self.get(var, dask=False)
                for j in range(self.size('spatial')[1] - 1):
                    print(f"row={i}, col={j}")
                    x0, y0, v0 = float(xvec[j]), float(yvec[i]), float(data[i, j])
                    x1, y1, v1 = float(xvec[j + 1]), float(yvec[i]), float(data[i, j + 1])
                    x2, y2, v2 = float(xvec[j + 1]), float(yvec[i+1]), float(data[i+1, j + 1])
                    x3, y3, v3 = float(xvec[j]), float(yvec[i+1]), float(data[i+1, j])
                    
                    if proj=='xy':

                        xs, ys = self.proj._xy(xvec[j:j+2], yvec[i:i+2], crs=self.proj.utm())
                        x0, x1 = tuple(xs)
                        y0, y1 = tuple(ys)
                        
                    elif proj == 'lonlat':
                        xs, ys = self.proj._lonlat(xvec[j:j+2], yvec[i:i+2], crs=self.proj.crs())
                        x0, x1 = tuple(xs)
                        y0, y1 = tuple(ys)
                    
                    # Skip NaN cells and fill single nan values
                    vals = np.array([v0, v1, v2, v3])
                    if np.isnan(vals).all():
                        continue
                    elif np.isnan(vals).any():
                        mask = np.isnan(vals)
                        vals[mask] = np.nanmin(vals)
                    
                    f.write(
                        f"SQ({x0},{y0},0,{x1},{y1},0,{x2},{y2},0,{x3},{y3},0){{{vals[0]},{vals[1]},{vals[2]},{vals[3]}}};\n"
                    )
            f.write("};\n")

    def _to_pos_sq_saturated(self, filename, proj, var, max_val, min_val):
        def expand_while_saturated(data, row, col):
            ct = 1
            while col+ct < Nx-1 and col+ct < Ny-1:
                # Edge of forbidden cols is ok, since we need squares to connect
                block = [col + ct in fc[0] for fc in forbidden_cols]
                if np.any(block):
                    return ct
                cut = data[row:row+ct+1, col:col+ct+1]
                if np.min(cut) >= max_val:
                    ct += 1
                elif np.max(cut) <= min_val:
                    ct += 1
                else:
                    return np.maximum(ct-1, 1)
            return ct
            

        xvec,yvec = self.x(native=True), self.y(native=True)
        data = self.get(var, dask=False)
        row = -1
        Ny, Nx = self.size('spatial')
        forbidden_cols = []
        with open(filename, "w") as f:
            f.write(f'View "{var}"'+' {\n')
            
            while row < Ny-2:
                col = 0
                row += 1
                forbidden_cols = [[fc[0], fc[1]-1] for fc in forbidden_cols]
                forbidden_cols = [fc for fc in forbidden_cols if fc[1]>0]
                print(f'row={row}/{Ny}')
                while col < Nx-2:
                    block = [col in fc[0] for fc in forbidden_cols]
                    if np.any(block):
                        col += 1
                        continue
                    ct = expand_while_saturated(data, row, col)

                    # Order needs to be clockwise or counterclockwise (here counter clockwise)
                    v0, v1, v2, v3 = data[row, col], data[row, col+ct], data[row+ct, col+ct], data[row+ct, col]
                    x0, x1, x2, x3 = xvec[col], xvec[col+ct], xvec[col+ct], xvec[col]
                    y0, y1, y2, y3 = yvec[row], yvec[row], yvec[row+ct], yvec[row+ct]

                    if ct > 1:
                        # Edge of this square is ok to start next square, since they need to connect
                        # Use these blocks for ct rounds
                        forbidden_cols.append([range(col, col+ct),ct])


                    # If we need reprojecting from lon-lat to xy or vice versa
                    if proj=='xy':
                        (x0, x1, x2, x3), (y0, y1, y2, y3) = self.proj._xy([x0,x1, x2, x3], [y0,y1,y2,y3], crs=self.proj.utm())
                    elif proj == 'lonlat':
                        (x0, x1, x2, x3), (y0, y1, y2, y3) = self.proj._lonlat([x0,x1, x2, x3], [y0,y1,y2,y3], crs=self.proj.crs())
                    
 
                    
                    vals = np.array([v0, v1, v2, v3])

                    # print(f"row=({row}, {row+ct}), col=({col}, {col+ct}), ct={ct}")
                    # print(f"x=({x0:.4f}, {x1:.4f}, {x2:.4f}, {x3:.4f}); y=({y0:.4f}, {y1:.4f}, {y2:.4f}, {y3:.4f})")
                    # print(f"val in ({np.nanmin(vals)}, {np.nanmax(vals)})")
                    # print(f'')      

                    # if row == 1 and col > 3931:
                    #     breakpoint()
                    col += ct  
                    # Skip NaN cells and fill single nan values
                    if np.isnan(vals).all():
                        continue
                    elif np.isnan(vals).any():
                        mask = np.isnan(vals)
                        vals[mask] = np.nanmin(vals)
                    
                    f.write(
                        f"SQ({x0},{y0},0,{x1},{y1},0,{x2},{y2},0,{x3},{y3},0){{{vals[0]},{vals[1]},{vals[2]},{vals[3]}}};\n"
                    )
            f.write("};\n")


    def to_pos(self, filename: str, var: Optional[str]=None, proj: Optional[str] = None, geom: str='SP'):
        """Writes the data to a gmsh pos-file. Only 2D-spatial files can be written.
        
        var[str]: The data to be written. No need to specify if only one variable is possible.
        proj[str]: None, 'xy' or 'lonlat'"""
        if geom not in ['SP', 'SQ']:
            raise ValueError(f"'geom' needs to be 'SP' (points) or 'SQ' squares, not {geom}.")

        if geom == 'SQ' and not self.is_gridded():
            raise SkeletonError("Can only write 'SQ' pos-file froma GriddedSkeleton!")
        
        if var is None:
            vars = self.core.data_vars('spatial', strict=False)
            vars = list(set(self.core.data_vars('noncoordinate')).intersection(vars))
            if len(vars) > 1:
                raise SkeletonError(f"Several spatial variables found ({vars})! Please specifuly with e.g. with var='{vars[0]}' which one to write.")
            var = vars[0]

        if proj == 'xy' and self.core.is_projected():
            proj = None
        elif proj == 'lonlat' and not self.core.is_projected():
            proj = None
        
        
        if proj is not None and proj not in ['xy', 'lonlat']:
            raise ValueError(f"'proj' must be None, 'xy', or 'lonlat', not {proj}!")


        if geom == 'SP':
            self._to_pos_sp(filename, proj, var)
        elif geom == 'SQ':
            self._to_pos_sq(filename, proj, var)
            #self._to_pos_sq_saturated(filename, proj, var, 100, 10)




    def ds(self, compile: bool = False, wrt: Optional[str] = None) -> Union[xr.Dataset, None]:
        """Returns the underlying xarray Dataset for the Skeleton.

        This method provides access to the underlying xarray Dataset associated with 
        the Skeleton. It can optionally add computed magnitudes and directions or 
        rotate directional data to align with the set coordinate reference system (CRS).

        Args:
            compile (bool, optional): If `True`, adds computed magnitudes and directional 
                variables to the Dataset. Note that this operation performs a deep copy 
                of the data and may be computationally expensive. Defaults to False.
            wrt (str, optional): If specified, rotates directional variables to align 
                with the set CRS (e.g., UTM or rotated pole) with respect to the given 
                coordinate system. Defaults to str.

        Returns:
            Union[xr.Dataset, None]: The underlying xarray Dataset. Returns `None` if 
            the Dataset does not exist.

        Notes:
            - If `compile=True`, the method computes and adds magnitudes and directions 
            to the Dataset.
            - If `wrt` is specified, the method applies rotation to directional variables 
            (e.g., wind directions) based on the set CRS with respect to the given coordinate system.

        Examples:
            Retrieving the underlying Dataset:
            >>> dataset = skeleton.ds()

            Retrieving the Dataset with computed magnitudes and directions:
            >>> compiled_dataset = skeleton.ds(compile=True)

            Retrieving the Dataset with projected directions:
            >>> projected_dataset = skeleton.ds(wrt='crs')

            Combining both options:
            >>> compiled_and_projected_dataset = skeleton.ds(compile=True, wrt='crs')
        """
        if not hasattr(self, "_ds_manager"):
            return None
        ds = self._ds_manager.ds()
        if compile or wrt is not None:
            ds = deepcopy(ds)
            if wrt is not None:
                for var in self.core.data_vars():
                    param = self.core.meta_parameter(var)
                    if param is None:
                        continue
                    if param.i_am() in ['x', 'y', 'north','east'] or param.dir_type() is not None:
                        ds[var] = self.get(var, data_array=True, wrt=wrt, squeeze=False)
                
            for mag in self.core.magnitudes():
                ds[mag] = self.get(mag, data_array=True, squeeze=False)
            for dirs in self.core.directions():
                ds[dirs] = self.get(dirs, data_array=True, wrt=wrt, squeeze=False)

        return ds

    def size(
        self, coord_group: str = "all", squeeze: bool = False, **kwargs
    ) -> tuple[int]:
        """Returns the size of the Skeleton for a specified coordinate group.

        This method computes the size (number of elements) of the Skeleton across 
        different groups of coordinates, such as all coordinates, spatial coordinates, 
        grid coordinates, or grid point coordinates. The size is returned as a tuple 
        of integers representing the size of each dimension in the specified group.

        Args:
            coord_group (str, optional): The coordinate group for which to calculate the size. 
                Must be one of:
                - `'all'` (default): Returns the size of the entire Skeleton.
                - `'spatial'`: Returns the size over spatial coordinates (`x`, `y`, `lon`, `lat`, `inds`).
                - `'nonspatial'`: Returns the size over all coordinates that are not spatial.
                - `'grid'`: Returns the size over grid coordinates (e.g., `z`, `time`) combined with spatial coordinates.
                - `'gridpoint'`: Returns the size over grid point coordinates (e.g., `frequency`, `direction`, or `time`).
            squeeze (bool, optional): If `True`, removes trivial dimensions (size 1) from the result. 
                Defaults to `False`.
            **kwargs: Can be used to slice data before calculating the size.

        Returns:
            tuple[int]: A tuple of integers representing the size of each dimension in the 
            specified coordinate group.

        Raises:
            KeyError: If `coord_group` is not one of `'all'`, `'spatial'`, `'grid'`, `'gridpoint'` or `'nonspatial'`.

        Notes:
            - If `squeeze=True`, trivial dimensions are removed from the size computation.
            - Use `coord_group='all'` to get the size of the entire Skeleton, or specify 
            other groups to focus on specific subsets of the coordinates.

        Examples:
            The skeleton is defined over coordinats ['time','lon','lat','freq','dir']
            Of these 'time' is added as a grid coord
            'freq' and 'dir' are added as gridpoint coords

            The size of the data is (1,100,50,25,36)

            Get the size of the entire Skeleton:
            >>> skeleton.size()
            (1,100,50,25,36)

            Get the size over spatial coordinates only:
            >>> skeleton.size(coord_group='spatial')
            (100, 50)

            Get the size over grid coordinates (includes spatial coordinates) `time`, `lon` and `lat`:
            >>> skeleton.size(coord_group='grid')
            (1, 100, 50)

            Get the size over grid point coordinates `freq`, `dir`:
            >>> skeleton.size(coord_group='gridpoint')
            (25, 36)

            Get the size of the entire Skeleton with trivial dimensions removed:
            >>> skeleton.size(coord_group='all', squeeze=True)
            (100,50,25,36)
        """
        if coord_group not in ["all", "spatial", "grid", "gridpoint", 'nonspatial']:
            raise KeyError(
                f"coords should be 'all', 'spatial', 'grid', 'gridpoint' or 'nonspatial', not {coord_group}!"
            )
        coords = self.core.coords(coord_group)
        if squeeze:
            coords = self.coord_squeeze(coords)
        return self._ds_manager.coords_to_size(coords, **kwargs)

    def shape(self, var, squeeze: bool = False, **kwargs) -> tuple[int]:
        """Returns the shape of a specific data variable in the Skeleton.

        This method computes the shape (size of each dimension) of a specific data 
        variable within the Skeleton. If the variable is a coordinate, its shape 
        is retrieved directly. Otherwise, the method calculates the shape based on 
        the coordinate group associated with the variable.

        Args:
            var (str): The name of the data variable for which to compute the shape.
            squeeze (bool, optional): If `True`, removes trivial dimensions (size 1) 
                from the result. Defaults to `False`.
            **kwargs: Can be used to slice data before calculating the size.

        Returns:
            tuple[int]: A tuple of integers representing the shape of the specified 
            data variable.

        Notes:
            - If the variable is a coordinate, its shape is retrieved directly.
            - If `squeeze=True`, trivial dimensions are removed from the shape computation.

        Examples:
            The skeleton is defined over coordinats ['time','lon','lat','freq','dir']
            The variable 'spec' is defined over all coordinates
            The variable 'reference_spec' is defined over 'freq', 'dir'

            The size of the data is (1,100,50,25,36)

            Get the shape of the 'spec' variable:
            >>> skeleton.shape('spec')
            (1,100,50)

            Get the squeezed shape of the 'spec' variable:
            >>> skeleton.shape('spec', squeeze=True)
            (100,50)

            Get the shape of the 'reference_spec' variable:
            >>> skeleton.size('reference_spec')
            (25, 36)
        """
        if var in self.core.coords("all"):
            return self.get(var, squeeze=False).shape
        coord_group = self.core.coord_group(var)
        return self.size(coord_group=coord_group, squeeze=squeeze, **kwargs)

    def inds(self, **kwargs) -> Union[np.ndarray, None]:
        """Returns the index variable for PointSkeletons. Defaults to None for GriddedSkeletons.
        
        **kwargs can be used for slicing"""
        return self.get("inds", **kwargs)

    def corners(self, proj: str,
        native: bool = False,
        strict: bool = False,
        crs: Optional[CRSValue] = None,
        expansion_factor: Optional[float] = None,):
        """The x- and y-coordinates for the corners of a GriddedSkeleton
        
        Args:
            proj (str): Projection for the corners. Must be one of:
                - `'xy'`: Projected corners.
                - `'lonlat'`: Sperical corners.
            native (bool, optional): If `True`, returns the edges in the native coordinate 
                reference system (CRS) without any transformations. Defaults to `False`.
            strict (bool, optional): If `True`, returns None if edges required in non-native system. 
                Defaults to `False`.
            crs (Optional[CRSValue], optional): The coordinate reference system 
                to use for transformations. Can be specified as an EPSG code (e.g., `4326`), 
                a CRS string, UTM Zone (e.g. (33, 'W')) or a dictionary. If `None`, defaults to the Skeleton's CRS. 
                Defaults to `None`.
            expansion_factor (Optional[float], optional): A factor to expand the edges 
                beyond their original range. For example, an `expansion_factor=1.1` expands 
                the edges by 10% on either side. If `None`, no expansion is applied. 
                Defaults to `None`.
        
        Returns:
            tuple[np.ndarray, np.ndarray]: Numpy arrays of the coordinates for the corner.
            Given in counterclockwise direction:
            [x0,x1,x2,x3], [y0,y1,y2,y3]

             (x3, y3) --- (x2,y2)
                |           |
                |           |
                |           |
             (x0, y0) --- (x1,y1) 


            If corners can not be determines, all values are None
        """
        if not self.is_gridded():
            raise SkeletonError(f"Corners can only be calculated for a GriddedSkeleton!")

        if proj not in ['xy', 'lonlat']:
            raise ValueError(f"'proj' must be 'xy' or 'lonlat', not {proj}!")
        
        slice_coord = 'x' if proj == 'xy' else 'lon'
        x0, x1 = self.isel(**{self.core.y_str: 0}).edges(coord=slice_coord, strict=strict, crs=crs, expansion_factor=expansion_factor)
        x3, x2 = self.isel(**{self.core.y_str: self.ny()-1}).edges(coord=slice_coord, strict=strict, crs=crs, expansion_factor=expansion_factor)

        slice_coord = 'y' if proj == 'xy' else 'lat'
        y0, y3 = self.isel(**{self.core.x_str: 0}).edges(coord=slice_coord, strict=strict, crs=crs, expansion_factor=expansion_factor)
        y1, y2 = self.isel(**{self.core.x_str: self.nx()-1}).edges(coord=slice_coord, strict=strict, crs=crs, expansion_factor=expansion_factor)
        
        return np.array([x0,x1,x2,x3]), np.array([y0,y1,y2,y3])


    def edges(
        self,
        coord: str,
        native: bool = False,
        strict: bool = False,
        crs: Optional[CRSValue] = None,
        expansion_factor: Optional[float] = None,
    ) -> tuple[float, float]:
        """Returns the minimum and maximum values (edges) of a specified coordinate.

        This method calculates the minimum and maximum values for a specified coordinate 
        (e.g., `x`, `y`, `lon`, `lat`) within the Skeleton. For spherical grids, it handles 
        conversions and projections if needed. An optional expansion factor can be applied 
        to expand the edges beyond their original range.

        Args:
            coord (str): The coordinate for which to calculate the edges. Must be one of:
                - `'x'`: Cartesian x-coordinate.
                - `'y'`: Cartesian y-coordinate.
                - `'lon'`: Longitude.
                - `'lat'`: Latitude.
            native (bool, optional): If `True`, returns the edges in the native coordinate 
                reference system (CRS) without any transformations. Defaults to `False`.
            strict (bool, optional): If `True`, returns None if edges required in non-native system. 
                Defaults to `False`.
            crs (Optional[CRSValue], optional): The coordinate reference system 
                to use for transformations. Can be specified as an EPSG code (e.g., `4326`), 
                a CRS string, UTM Zone (e.g. (33, 'W')) or a dictionary. If `None`, defaults to the Skeleton's CRS. 
                Defaults to `None`.
            expansion_factor (Optional[float], optional): A factor to expand the edges 
                beyond their original range. For example, an `expansion_factor=1.1` expands 
                the edges by 10% on either side. If `None`, no expansion is applied. 
                Defaults to `None`.

        Returns:
            tuple[float, float]: A tuple representing the minimum and maximum values of the 
            specified coordinate. If the coordinate cannot be determined, returns `(None, None)`.

        Raises:
            KeyError: If the provided `coord` is not one of `'x'`, `'y'`, `'lon'`, or `'lat'`.

        Notes:
            - For Cartesian coordinates (`x`, `y`), the method retrieves the values using 
            the Skeleton's `x` and `y` methods. If these are unavailable, it falls back 
            to the `xy` method.
            - If `native=True`, the edges are returned in the native CRS without conversion.
            - If `expansion_factor` is provided, the edges are expanded symmetrically based 
            on the range of the coordinate values.

        Examples:
            Get the edges of longitude:
            >>> data = GriddedSkeleton(lon=(10, 20), lat=(50, 60)) # Best estimate UTM-zone (32, 'U') set automatically
            >>> data.edges('lon')
            (10.0, 20.0)

            Get the edges of the x-coordinate (Cartesian projection):
            >>> data.edges('x')
            (555776.2667518167, 1287473.8976382306)

            Get the edges of latitude with a 10% expansion factor:
            >>> data.edges('lat', expansion_factor=1.1)
            (49.5, 60.5)

            Attempt to get the edges of the y-coordinate, enforcing strict mode:
            >>> data.edges('y', strict=True)
            (None, None)  # Returns None because the y-coordinate is estimated, not native.

            Get the edges of the x-coordinate in the native CRS, i.e. lon-lat WGS84:
            >>> data.edges('x', native=True)
            (10.0, 20.0)

            Get edges in another projection
            >>> data.edges('x', crs=(33,'W'))
            (141743.63163730752, 858256.3683626924)
        """
        if coord not in ["x", "y", "lon", "lat"]:
            raise KeyError("coord need to be 'x', 'y', 'lon' or 'lat'.")

        if coord in ["x", "y"]:
            x, y = self.x(native=native, strict=strict, crs=crs), self.y(native=native, strict=strict, crs=crs)
            if x is None:
                x, y = self.xy(native=native, strict=strict, crs=crs)
        else:
            x, y = self.lon(native=native, strict=strict, crs=crs), self.lat(native=native, strict=strict, crs=crs)
            if x is None:
                x, y = self.lonlat(native=native, strict=strict, crs=crs)
        
        if coord in ["x", "lon"]:
            val = x
        else:
            val = y
        if val is None:
            return (None, None)

        if expansion_factor:
            length = float(np.max(val))-float(np.min(val))
            pad = length*(expansion_factor-1)/2
            return  (float(np.min(val))-pad, float(np.max(val)+pad))

        return  (float(np.min(val)), float(np.max(val)))
    
    def nx(self) -> int:
        """Length of x/lon-vector."""
        return len(self.x(native=True))

    def ny(self) -> int:
        """Length of y/lat-vector."""
        return len(self.y(native=True))

    def coord_dict(self, coord_group: str = "all") -> dict[str, np.ndarray]:
        """Returns a coord dictionary containing all coordinates of the given coordinate group.

        for 'all' the dict can be used to recreate the Skeleton."""
        coords = list(set(self.core.coords(coord_group)) - set(["inds"]))
        if coord_group in ["all", "spatial", "grid"]:
            coords = coords + self.core.data_vars("spatial")
        return {c: self.get(c) for c in coords}

    def yank_point(
        self,
        lon: Optional[CoordinateValue] = None,
        lat: Optional[CoordinateValue] = None,
        x: Optional[CoordinateValue] = None,
        y: Optional[CoordinateValue] = None,
        unique: bool = False,
        fast: bool = True,
        npoints: int = 1,
        gridded_shape: Optional[tuple[int]] = None,
        ravel: bool = True,
    ) -> dict[str, np.ndarray]:
        """Finds the nearest points to specified coordinates and returns their indices.

        This method identifies the points in the Skeleton that are closest to the given 
        `x-y` or `lon-lat` coordinates and returns a dictionary containing the indices 
        of the nearest points, as well as the distance to those points. The method supports 
        both `PointSkeleton` and `GriddedSkeleton` and provides flexible options for handling 
        unique points, search speed, and grid structures.

        Args:
            lon (CoordinateValue, optional): Longitude(s) of the point(s) to search for. 
                Defaults to None.
            lat (CoordinateValue, optional): Latitude(s) of the point(s) to search for. 
                Defaults to None.
            x (CoordinateValue, optional): Cartesian x-coordinate(s) of the point(s) 
                to search for. Defaults to None.
            y (CoordinateValue, optional): Cartesian y-coordinate(s) of the point(s) 
                to search for. Defaults to None.
            unique (bool, optional): If `True`, ensures that only unique points are returned 
                (removes duplicates). Defaults to False.
            fast (bool, optional): If `True`, uses UTM Cartesian search for faster computations, 
                particularly at low latitudes.
                Defaults to True, but for points outside valid UTM range falls back to False. 
            npoints (int, optional): The number of nearest points to find. Defaults to 1.
            gridded_shape (Optional[tuple[int]], optional): The shape of the grid (e.g., `(ny, nx)`) 
                to compute `inds_x` and `inds_y` when working with a raveled 2D matrix. 
                This is useful for converting raveled indices back to grid-based indices. Defaults to None.

        Returns:
            dict[str, np.ndarray]: A dictionary containing the indices and distances of the nearest points:
                - `'dx'`: The distance(s) to the nearest point(s) in meters.
                - For `PointSkeleton`: The dictionary includes the key `'inds'` (indices of the closest points).
                - For `GriddedSkeleton`: The dictionary includes the keys `'inds_x'` and `'inds_y'` 
                (grid-based indices of the closest points).

        Notes:
            - Setting `unique=True` removes repeated points from the result, ensuring each returned point is unique.
                Else, the number of returned points match the number of query points, but can have duplicates.
            - Using `fast=True` enables a faster UTM Cartesian search, which is available at lower latitudes.
            - The `gridded_shape` argument is essential when working with raveled grids, as it allows the method 
            to compute the grid-based indices (`inds_x`, `inds_y`) from the raveled indices.

        Examples:
            Example with a `GriddedSkeleton`:
            >>> grid = GriddedSkeleton(lon=(10, 11), lat=(0, 1))
            >>> grid.set_spacing(nx=10, ny=5)
            >>> ind_dict_gridded = grid.yank_point(lon=10.09, lat=0.51)
            >>> print(ind_dict_gridded)
            {'inds_x': array([1]), 'inds_y': array([2]), 'dx': array([2596.57832039])}

            Example with a `PointSkeleton`:
            >>> lon, lat = grid.lonlat() # Ravels points from previous example
            >>> points = PointSkeleton(lon=lon, lat=lat)
            >>> ind_dict = points.yank_point(lon=10.09, lat=0.51)
            >>> print(ind_dict)
            {'inds': array([21]), 'dx': array([2596.57832039])}
            >>> ind_dict = points.yank_point(lon=10.09, lat=0.51, gridded_shape=grid.size())
            >>> print(ind_dict)
            {'inds': array([21]), 'dx': array([2596.57832039]), 'inds_x': array([1]), 'inds_y': array([2])}

            Example finding multiple nearest points:
            >>> ind_dict = grid.yank_point(lon=10.09, lat=0.51, npoints=3)
            >>> print(ind_dict)
            {'inds_x': array([1, 0, 2]), 'inds_y': array([2, 2, 2]), 'dx': array([ 2596.57832039, 10076.86077525, 14756.94307178])}

            Example yanking several points:
            >>> ind_dict = grid.yank_point(lon=(10.09,10.11,10.5), lat=(0.51,0.49,0.8))
             >>> print(ind_dict)
            {'inds_x': array([1, 1, 4]), 'inds_y': array([2, 2, 3]), 'dx': array([2596.57832039, 1112.40474332, 8294.42706169])}
            >>> ind_dict = grid.yank_point(lon=(10.09,10.11,10.5), lat=(0.51,0.49,0.8), unique=True)
             >>> print(ind_dict)
            {'inds_x': array([1, 4]), 'inds_y': array([2, 3]), 'dx': array([2596.57832039, 8294.42706169])}        
        """

        xy_given = x is not None and y is not None
        lonlat_given = lon is not None and lat is not None
        if not xy_given and not lonlat_given:
            raise ValueError("Give either x-y pair or lon-lat pair!")

        if self.core.is_cartesian():
            fast = True

        x = sanitize.force_to_iterable(x)
        y = sanitize.force_to_iterable(y)
        lon = sanitize.force_to_iterable(lon)
        lat = sanitize.force_to_iterable(lat)
        # If lon/lat is given, convert to cartesian and set grid UTM zone to match the query point
        if lon is not None and lat is not None:
            inds, dx = self._yank_using_lonlat(lon, lat, fast, npoints)
        else:
            inds, dx = self._yank_using_xy(x, y, fast, npoints)

        if unique:
            ravel = True

        if ravel:
            inds = inds.ravel()
            dx = dx.ravel()

        if unique:
            inds, ii = np.unique(inds, return_index=True)
            dx = np.array(dx)
            dx=dx[ii]

        if self.is_gridded():
            inds_y, inds_x = np.unravel_index(inds, self.size('spatial'))
            return {
                "inds_x": inds_x,
                "inds_y": inds_y,
                "dx": dx,
            }
        else:
            if gridded_shape is None:
                return {"inds": inds, "dx": dx}
            if self.nx() != np.prod(gridded_shape):
                raise ValueError(
                    f"Number of elements in 'gridded_shape' ({gridded_shape}) does not match elements in skeleton ({self.nx()}!"
                )
            yi, xi = np.unravel_index(inds, gridded_shape)
            return {
                "inds": inds,
                "dx": dx,
                "inds_x": xi,
                "inds_y": yi,
            }

    def _yank_using_xy(
        self, x: np.ndarray, y: np.ndarray, fast: bool, npoints: int
    ) -> dict[str, np.ndarray]:
        """Finds the indeces of nearest points and distances if x,y coordinates are provided"""
        if self.proj.is_engineering():
            lat, lon = None, None
            self_proj = None
        else:
            if not self.core.is_cartesian():
                self_proj = self.proj.utm()
            else:
                self_proj = self.proj.crs()
            lon, lat = self.proj._lonlat(x, y, crs=self_proj)
            

        inds, dx = self._yank_inds(x, y, lon, lat, self_proj, fast, npoints)
        return inds, dx

    def _yank_using_lonlat(
        self, lon: np.ndarray, lat: np.ndarray, fast: bool, npoints: int
    ) -> tuple[np.ndarray, np.ndarray]:
        """Finds the indeces of nearest points and distances if lon,lat coordinates are provided"""
        if self.proj.is_engineering():
            raise ProjectionError(f"Can't find points with lon-lat when Skeleton is defined with an engineering CRS!")


        inds = np.full((len(lon), npoints), -1).astype(int)
        dx = np.full((len(lon), npoints), np.nan)



        if self.core.is_cartesian():
            crs_to_use = [self.proj.crs()] * len(lon)
        else:
            crs_to_use = [None] * len(lon)
            for n, (lo, la) in enumerate(zip(lon, lat)):
                lo, la = np.array([lo]), np.array([la])
                crs_to_use[n] = self.proj._optimal_utm(lon=lo, lat=la)

        crs_values = set(crs_to_use)
        # Group same UTM zones to make fewer calls
        for crs in crs_values:
            mask_i = [cv == crs for cv in crs_to_use]
            x, y = self.proj._xy(lon=lon[mask_i], lat=lat[mask_i], crs=crs)
            inds[mask_i,:], dx[mask_i,:] = self._yank_inds(x, y, lon[mask_i], lat[mask_i], crs, fast, npoints)

        return inds, dx

    def _yank_inds(
        self,
        x: np.ndarray,
        y: np.ndarray,
        lon: np.ndarray,
        lat: np.ndarray,
        crs_to_use: tuple[int, str],
        fast: bool,
        npoints: int,
    ) -> tuple[np.ndarray, np.ndarray]:
        """Applies a cartesian or spherical search on given coordinates, finding nearest points and returning indeces and distances."""
        xlist, ylist = self.xy(crs=crs_to_use)
        lonlist, latlist = self.lonlat()

        if np.any(
            np.isnan(ylist)
        ):  # Some over 84 deg latitudes means we can't calculate shorest cartesian distance
            fast = False

        if x is not None:
            number_of_points = len(x)
        else:
            number_of_points = len(lon)

        if lat is not None:
            out_of_range_lats = np.logical_or(lat > 84, lat < -80)
        else:
            out_of_range_lats = np.full(number_of_points, False)

        dxx = np.full((number_of_points, npoints), np.nan)
        ii = np.full((number_of_points, npoints), np.nan)

        if not fast:
            bad_inds = np.array(range(number_of_points))
            good_inds = np.array([])
        else:
            bad_inds = np.where(out_of_range_lats)[0]
            good_inds = np.where(np.logical_not(out_of_range_lats))[0]

        if len(good_inds):
            dxx[good_inds], ii[good_inds] = distance_funcs.min_cartesian_distance(
                    x[good_inds], y[good_inds], xlist, ylist, npoints
                )
        if len(bad_inds):
            for n in bad_inds:
                dxx[n], ii[n] = distance_funcs.min_distance(
                    lon[n], lat[n], lonlist, latlist, npoints
                )


        return ii.astype(int), dxx

    @property
    def name(self) -> str:
        return self._ds_manager.get_attrs().get('_global_').get('name') or 'LonelySkeleton'

    @name.setter
    def name(self, new_name: str) -> None:
        if isinstance(new_name, str):
            self.meta.append({'name': new_name})
        else:
            raise ValueError("name needs to be a string")

    def _chunk_tuple_from_dict(self, chunk_dict: dict) -> tuple[int]:
        """Determines a tuple of chunks based on a dict of coordinates and chunks"""
        chunk_list = []
        for coord in self.core.coords():
            chunk_list.append(chunk_dict.get(coord, "auto"))
        return tuple(chunk_list)

    def iterate(self, coords: Optional[list[str]] = None):
        """Return an iterator object for iterating over a list of coordinates.

        E.g. to iterates first over 'time' values, and then over 'z' values:
        for slice in skeleton.iterate(['time','z']):
            pass


        Default is the defined 'grid' coord group (including basic spatial coords), which is identical to:
        for slice in skeleton:
            pass
        """
        coords = coords or self.core.coords("grid")
        return iter(self)(coords)

    def __iter__(self):
        """Equal to calling skeleton.iterate()"""
        coords_dict = {coord: self.get(coord) for coord in self.core.coords("all")}
        return SkeletonIterator(
            coords_dict,
            self.core.coords("grid"),
            self,
        )

    def __repr__(self) -> str:
        def string_of_coords(list_of_coords) -> str:
            if not list_of_coords:
                return ""
            string = "("
            for c in list_of_coords:
                string += f"{c}, "
            string = string[:-2]
            string += ")"
            return string

        string = f"<{type(self).__name__} ({self.__class__.__base__.__name__})>\n"

        string += f"{' Coordinate groups ':-^80}" + "\n"
        string += f"{'Spatial:':12}"

        string += string_of_coords(self.core.coords("spatial")) or "*empty*"
        string += f"\n{'Grid:':12}"
        string += string_of_coords(self.core.coords("grid")) or "*empty*"
        string += f"\n{'Gridpoint:':12}"
        string += string_of_coords(self.core.coords("gridpoint")) or "*empty*"

        string += f"\n{'All:':12}"
        string += string_of_coords(self.core.coords("all")) or "*empty*"

        string += "\n" + f"{' Xarray ':-^80}" + "\n"
        string += self.ds().__repr__()

        empty_vars = self._ds_manager.empty_vars()
        empty_masks = self._ds_manager.empty_masks()

        if empty_masks or empty_vars:
            string += "\n" + f"{' Empty data ':-^80}"

            if empty_vars:
                if len(empty_vars) > 3:
                    empty_vars = [empty_vars[0]] + [f'... (total of {len(empty_vars)}, use .core to view all variables)'] + [empty_vars[-1]]
                string += "\n" + "Empty variables:"
                max_len = len(max(empty_vars, key=len))
                for var in empty_vars:
                    if var[0:3] == '...':
                        string += f"\n    {var:{max_len+2}}"
                    else:
                    
                        string += f"\n    {var:{max_len+2}}"
                        string += string_of_coords(
                            self.core.coords(self.core.coord_group(var))
                        )
                        string += f":  {self.core.default_value(var)}"
                        meta_parameter = self.core.meta_parameter(var)
                        if meta_parameter is not None:
                            string += f" [{meta_parameter.units()}]"
                            string += f" {meta_parameter.standard_name()}"

            if empty_masks:
                if len(empty_masks) > 3:
                    empty_masks = [empty_masks[0]] + [f'... (total of {len(empty_masks)}, use .core to view all masks)'] + [empty_masks[-1]]
                string += "\n" + "Empty masks:"
                max_len = len(max(empty_masks, key=len))
                for mask in empty_masks:
                    if mask[0:3] == '...':
                        string += f"\n    {mask:{max_len+2}}"
                    else:
                    
                        string += f"\n    {mask:{max_len+2}}"
                        string += string_of_coords(
                            self.core.coords(self.core.coord_group(mask))
                        )
                        string += f":  {bool(self.core.default_value(mask))}"

        magnitudes = self.core.magnitudes()

        if magnitudes:
            string += "\n" + f"{' Magnitudes and directions ':-^80}"
            for key in magnitudes:
                value = self.core.get(key)
                string += f"\n  {key}: magnitude of ({value.x},{value.y})"

                meta_parameter = self.core.meta_parameter(key)
                if meta_parameter is not None:
                    string += f" [{meta_parameter.units()}]"
                    string += f" {meta_parameter.standard_name()}"

        directions = self.core.directions()
        if directions:
            for key in directions:
                value = self.core.get(key)
                string += f"\n  {key}: direction of ({value.x},{value.y})"
                meta_parameter = self.core.meta_parameter(key)
                if meta_parameter is not None:
                    string += f" [{meta_parameter.units()}]"
                    string += f" {meta_parameter.standard_name()}"

        string += "\n" + "-" * 80

        return string


def _modified_name(old_name: str) -> str:
    if "Modified" in old_name:
        return old_name
    return f"Modified{old_name}"


def _determine_inds(coord_slice, all_vals):
       

    if isinstance(coord_slice,(Iterable, int)):
        coord_slice = np.atleast_1d(coord_slice) 
        coord_inds = []
        for val in coord_slice:
            coord_inds.append(np.where(np.isclose(all_vals, val, atol=1e-8))[0])
        coord_inds = np.unique(np.concatenate(coord_inds))
        return coord_inds
    
    if coord_slice is None:
        start, stop = np.nanmin(all_vals), np.nanmax(all_vals)
    else:
        if coord_slice.step is not None:
            raise ValueError("PointSkeletons can't be sliced with a step!")
        start, stop = coord_slice.start, coord_slice.stop

    coord_inds = np.where(
        np.logical_and(
            all_vals >= start,
            all_vals <= stop,
        )
    )[0]
    return coord_inds

def _find_variable_in_core(name: MetaParameter, core: CoordinateManager, verbose: bool) -> str:
    """Finds a geo-parameter in the core, accounting for that we might have been given an opposite direction (DirTo instead of Dir)
    or that we might have a projected vs lonlat co,mponent
    
    Sets the dir_type and projected accordingly if not explicitly given by the user"""
    if logger.is_verbose(verbose):
        logger.log.info(f"Requested geo-parameter {name}")
    
    names = core.find(name)
    if len(names) > 0:
        if logger.is_verbose(verbose):
            logger.log.info(f"Found directional geo-parameter {names} in dataset")
   
    if len(names) > 1:
        if name.name in names:
            if logger.is_verbose(verbose):
                logger.log.info(f"Found {names} matching {name}. Choose '{name.name}' based on {name.__class__.__name__}.name.")            
            names = [name.name]
    
    if len(names) == 0:
        raise UnknownVariableError(f"Variable matching {name} not found!")
    if len(names) > 1:
        raise UnknownVariableError(
            f"Found several variables ({names}) matching {name}!"
        )
    name = names[0]
    if logger.is_verbose(verbose):
        logger.log.info(f"Reading variable '{name}'")

    return name


def _find_variable_in_core_complex(name: MetaParameter, core: CoordinateManager, dir_type: str, wrt: CRSValue, verbose: bool) -> str:
    """Finds a geo-parameter in the core, accounting for that we might have been given an opposite direction (DirTo instead of Dir)
    or that we might have a projected vs lonlat co,mponent
    
    Sets the dir_type and projected accordingly if not explicitly given by the user"""
    if logger.is_verbose(verbose):
        logger.log.info(f"Requested geo-parameter {name}")
    
    if name.dir_type() is not None:
        # Allows getting with e.g. gp.wave.DirpTo when skeleton has gp.wave.Dirp
        for key, var in name.my_family().items():
            if key in {'direction', 'opposite_direction'}:
                names = core.find(var)
                if len(names) > 0:
                    if logger.is_verbose(verbose):
                        logger.log.info(f"Found directional geo-parameter {var} in dataset")
                    if dir_type is None:
                        dir_type = name.dir_type()
                        if logger.is_verbose(verbose):
                            logger.log.info(f"'dir_type' not specified, setting to '{dir_type}'")
                    break
    elif name.i_am() in ['x','y','east','north']:
        for key, var in name.my_family().items():
            if key in {'x', 'y', 'east', 'north'}:
                names = core.find(var)
                if len(names) > 0:
                    if logger.is_verbose(verbose):
                        logger.log.info(f"Found component geo-parameter {var} in dataset")
                    if wrt is None:
                        wrt = 'crs' if var.projection_type() == 'xy' else 'lonlat'
                        if logger.is_verbose(verbose):
                            logger.log.info(f"'wrt' not specified, setting to '{wrt}'")
                    break
    else:
        names = core.find(name)
    
    if len(names) > 1:
        if name.name in names:
            if logger.is_verbose(verbose):
                logger.log.info(f"Found {names} matching {name}. Choose '{name.name}' based on {name.__class__.__name__}.name.")            
            names = [name.name]
    
    if len(names) == 0:
        raise UnknownVariableError(f"Variable matching {name} not found!")
    if len(names) > 1:
        raise UnknownVariableError(
            f"Found several variables ({names}) matching {name}!"
        )
    name = names[0]
    if logger.is_verbose(verbose):
        logger.log.info(f"Reading variable '{name}'")

    return name, dir_type, wrt



def _dir_type_consistency_check(name: str, core: CoordinateManager, dir_type: str):
    """Checks the consistency of the directional type.

    Raiser DirTypeError if no dir_type is possible for the variable.
    """

    # Catch illegal dir_types that might have been given
    if dir_type not in ["to", "from", "math", None]:
        raise DirTypeError(
            f"'dir_type' needs to be 'to', 'from' or 'math' (or None), not {dir_type}"
        )

    core_dir_type = core.get_dir_type(name)
    if core_dir_type is None: # Non-directional parameter
        # Don't allow specifying dir_type since it doesn't make any sense
        if dir_type is not None:
            raise DirTypeError
    

def _determine_projection_to_do(name: str, core: CoordinateManager, wrt: Union[str, CRSValue, None], is_engineering: bool, safe:bool=True) -> list[tuple]:
    """Determines which projections needs to be done before storing the data"""
    
    # If variable is not a component or a direction, ignore projection information
    if not core.is_component(name) and not core.is_direction(name):
        return []

    # The data is assumed to be as already specified be the skeleton cf convention
    # No reprojecting needed
    if wrt is None:
        return []

    #if is_engineering and wrt != 'crs':
    #    raise ProjectionError(f'Cannot project data to {wrt} from an engineering coordinate system!')

    # We won't raise errors her, but just ignore the request for projection
    # This is because the reqest is necessarily not from the user, but e.g. from getting wind direction
    if is_engineering:
        if not safe:
            return []

    if hasattr(wrt, 'to_epsg'):
        if wrt.to_epsg() == 4326:
            wrt = 'lonlat'

    # What is the rotational convention defined by the metadata?
    if core.values_are_projected(name) and core.is_projected():
        target_crs = 'crs'
    else:
        target_crs = 'lonlat'
    
    # If the specified CRS is the same as the cf-convention in skeleton -> do nothing
    if target_crs == 'lonlat' and wrt == 'lonlat':
        return []
    if target_crs == 'crs' and (wrt == 'crs' or wrt == core.proj.crs()):
        return []

    #if wrt == target_crs: # or :
    #    return []


    # Otherwise rotate or unrotate    
    if wrt == 'lonlat': 
        if not core.is_projected(): # 'lonlat', and 'crs' are the same in this case
            return []
        if safe and is_engineering:
            raise ProjectionError(f"Can't rotate data from lon-lat convention to x-y engineering convention!")
        return [('lonlat','crs')]
    if wrt == 'crs':
        if not core.is_projected(): # 'lonlat', and 'crs' are the same in this case
            return []
        if safe and is_engineering:
            raise ProjectionError(f"Can't rotate data from x-y engineering convention to lon-lat convention!")
        return [('crs','lonlat')]

    if target_crs == 'lonlat':
        return [(wrt,'lonlat')]
    elif target_crs == 'crs':
        if safe and is_engineering:
            raise ProjectionError(f"Can't rotate data from given 'crs' convention to x-y engineering convention!")
        return [(wrt, 'lonlat'), ('lonlat', 'crs')]

