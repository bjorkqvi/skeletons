from ... import logger 

def xr_regrid_gridded_to_gridded(data, new_grid, new_data, verbose, method: str='nearest', drop_nan: bool=False, mask_nan: float=None,**kwargs):
    """Regrids gridded data using RegularGridInterpolator, which is faster than griddata"""
    
    if not data.is_gridded():
        raise Exception('Input data needs to be gridded!')

    if not new_data.is_gridded():
        raise Exception('Requested grid needs to be gridded!')
    
    if logger.is_verbose(verbose):
        logger.log.info(f"Using method '{method}'")
    
    if drop_nan:
        pass
        #if logger.is_verbose(verbose):
        #    logger.log.info(f'Cannot drop nans and keep data gridded. Redirecting interpolation to {xr_regrid_point_data}')
        #new_data = xr_regrid_point_data(data, new_grid, new_data, verbose, method=method, drop_nan=drop_nan, mask_nan=mask_nan,**kwargs)
        #return new_data

    if data.core.is_projected():
        x_target = new_data.xgrid(crs=data.proj.crs())
        y_target = new_data.ygrid(crs=data.proj.crs())
    else:
        x_target = new_data.longrid()
        y_target = new_data.latgrid()

    # x_expanded = False
    # if data_doesnt_cover_request(x,y,xq,yq) and not data.core.is_projected():
    #     if data_close_to_wrapping_180(x, data.dlon()):
    #         if logger.is_verbose(verbose):
    #             logger.log.info("Data doesn't cover requested area. Trying to see if it is a +-180 longitude wrapping issue...")
    #         x = np.concatenate(([x[-1]-360], x, [x[0]+360]))
    #         x_expanded = True

    if logger.is_verbose(verbose):
        if mask_nan is not None:
            logger.log.info(f"Replacing nan values with {mask_nan}")

    for var_name in data.core.data_vars('all'):
        da = data.get(var_name, strict=True, data_array=True)
        if da is not None:
            
            query = {data.core.x_str: (("y", "x"), x_target), data.core.y_str:(("y", "x"), y_target)}
            
            da_i = da.interp(**query, method=method)
            if mask_nan is not None:
                da_i = da_i.fillna(mask_nan)
            meta = data.core.meta_parameter(var_name)
            if meta.i_am() in ['x', 'y']:
                wrt = data.proj.crs()
            else:
                wrt = None
            new_data.set(var_name, da_i.data, wrt=wrt)

    return new_data

def xr_regrid_gridded_to_point(data, new_grid, new_data, verbose, method: str='nearest', drop_nan: bool=False, mask_nan: float=None,**kwargs):
    """Regrids gridded data using RegularGridInterpolator, which is faster than griddata"""
    
    if not data.is_gridded():
        raise Exception('Input data needs to be gridded!')

    if new_data.is_gridded():
        raise Exception('Requested grid needs to be not gridded!')
    
    if logger.is_verbose(verbose):
        logger.log.info(f"Using method '{method}'")
    
    if drop_nan:
        pass
        #if logger.is_verbose(verbose):
        #    logger.log.info(f'Cannot drop nans and keep data gridded. Redirecting interpolation to {xr_regrid_point_data}')
        #new_data = xr_regrid_point_data(data, new_grid, new_data, verbose, method=method, drop_nan=drop_nan, mask_nan=mask_nan,**kwargs)
        #return new_data

    if data.core.is_projected():
        x_target, y_target = new_data.xy(crs=data.proj.crs())
    else:
        x_target, y_target = new_data.lonlat()

    # x_expanded = False
    # if data_doesnt_cover_request(x,y,xq,yq) and not data.core.is_projected():
    #     if data_close_to_wrapping_180(x, data.dlon()):
    #         if logger.is_verbose(verbose):
    #             logger.log.info("Data doesn't cover requested area. Trying to see if it is a +-180 longitude wrapping issue...")
    #         x = np.concatenate(([x[-1]-360], x, [x[0]+360]))
    #         x_expanded = True

    if logger.is_verbose(verbose):
        if mask_nan is not None:
            logger.log.info(f"Replacing nan values with {mask_nan}")

    for var_name in data.core.data_vars('all'):
        da = data.get(var_name, strict=True, data_array=True)
        if da is not None:
            
            query = {data.core.x_str: ("inds", x_target), data.core.y_str:("inds", y_target)}
            
            da_i = da.interp(**query, method=method)
            if mask_nan is not None:
                da_i = da_i.fillna(mask_nan)
            meta = data.core.meta_parameter(var_name)
            if meta.i_am() in ['x', 'y']:
                wrt = data.proj.crs()
            else:
                wrt = None
            new_data.set(var_name, da_i.data, wrt=wrt)

    return new_data


def xr_regrid_point_to_point(data, new_grid, new_data, verbose, method: str='nearest', drop_nan: bool=False, mask_nan: float=None,**kwargs):
    """Regrids gridded data using RegularGridInterpolator, which is faster than griddata"""
    
    if data.is_gridded():
        raise Exception('Input data needs to be not gridded!')

    if new_data.is_gridded():
        raise Exception('Requested grid needs to be not gridded!')
    
    if logger.is_verbose(verbose):
        logger.log.info(f"Using method '{method}'")
    
    if drop_nan:
        pass
        #if logger.is_verbose(verbose):
        #    logger.log.info(f'Cannot drop nans and keep data gridded. Redirecting interpolation to {xr_regrid_point_data}')
        #new_data = xr_regrid_point_data(data, new_grid, new_data, verbose, method=method, drop_nan=drop_nan, mask_nan=mask_nan,**kwargs)
        #return new_data



    # x_expanded = False
    # if data_doesnt_cover_request(x,y,xq,yq) and not data.core.is_projected():
    #     if data_close_to_wrapping_180(x, data.dlon()):
    #         if logger.is_verbose(verbose):
    #             logger.log.info("Data doesn't cover requested area. Trying to see if it is a +-180 longitude wrapping issue...")
    #         x = np.concatenate(([x[-1]-360], x, [x[0]+360]))
    #         x_expanded = True

    if logger.is_verbose(verbose):
        if mask_nan is not None:
            logger.log.info(f"Replacing nan values with {mask_nan}")

    if method != 'nearest':
        raise ValueError(f"'method' can only be 'nearest' when using xarray to regrid from a PointSkeleton. Use e.g. engine='scipy' instead.")
    if data.core.is_projected():
        x_target, y_target = new_data.xy(crs=data.proj.crs())
    else:
        x_target, y_target = new_data.lonlat()
    
    # Does a cartesian nearest neighbour search
    inds_dict = data.yank_point(**{data.core.x_str: x_target, data.core.y_str: y_target})
    
    ds_i = data.ds().isel(inds=inds_dict['inds'])
    if mask_nan is not None:
        ds_i = ds_i.fillna(mask_nan)
    for var in new_data.core.data_vars('nonspatial'):
        raw_data = data.get(var)
        if raw_data is not None:
            raw_data = ds_i[var]
            meta = data.core.meta_parameter(var)
            if meta.i_am() in ['x', 'y']:
                wrt = data.proj.crs()
            else:
                wrt = None
            new_data.set(var, raw_data, wrt=wrt)

    return new_data

def xr_regrid_point_to_gridded(data, new_grid, new_data, verbose, method: str='nearest', drop_nan: bool=False, mask_nan: float=None,**kwargs):
    """Regrids gridded data using RegularGridInterpolator, which is faster than griddata"""
    
    if data.is_gridded():
        raise Exception('Input data needs to be not gridded!')

    if not new_data.is_gridded():
        raise Exception('Requested grid needs to be gridded!')
    
    if logger.is_verbose(verbose):
        logger.log.info(f"Using method '{method}'")
    
    if drop_nan:
        pass
        #if logger.is_verbose(verbose):
        #    logger.log.info(f'Cannot drop nans and keep data gridded. Redirecting interpolation to {xr_regrid_point_data}')
        #new_data = xr_regrid_point_data(data, new_grid, new_data, verbose, method=method, drop_nan=drop_nan, mask_nan=mask_nan,**kwargs)
        #return new_data



    # x_expanded = False
    # if data_doesnt_cover_request(x,y,xq,yq) and not data.core.is_projected():
    #     if data_close_to_wrapping_180(x, data.dlon()):
    #         if logger.is_verbose(verbose):
    #             logger.log.info("Data doesn't cover requested area. Trying to see if it is a +-180 longitude wrapping issue...")
    #         x = np.concatenate(([x[-1]-360], x, [x[0]+360]))
    #         x_expanded = True

    if logger.is_verbose(verbose):
        if mask_nan is not None:
            logger.log.info(f"Replacing nan values with {mask_nan}")

    if method != 'nearest':
        raise ValueError(f"'method' can only be 'nearest' when using xarray to regrid from a PointSkeleton. Use e.g. engine='scipy' instead.")
    if data.core.is_projected():
        x_target, y_target = new_data.xy(crs=data.proj.crs())
    else:
        x_target, y_target = new_data.lonlat()
    
    # Does a cartesian nearest neighbour search
    inds_dict = data.yank_point(**{data.core.x_str: x_target, data.core.y_str: y_target})
    
    ds_i = data.ds().isel(inds=inds_dict['inds'])
    if mask_nan is not None:
        ds_i = ds_i.fillna(mask_nan)
    for var in new_data.core.data_vars('nonspatial'):
        raw_data = data.get(var)
        if raw_data is not None:
            raw_data = ds_i[var]
            meta = data.core.meta_parameter(var)
            if meta.i_am() in ['x', 'y']:
                wrt = data.proj.crs()
            else:
                wrt = None
            new_data.set(var, raw_data.data, fit_to_data=True, wrt=wrt)

    return new_data

xr_regridders = {'gridded_to_gridded': xr_regrid_gridded_to_gridded,
                 'gridded_to_point': xr_regrid_gridded_to_point,
                 'point_to_point': xr_regrid_point_to_point, 
                 'point_to_gridded': xr_regrid_point_to_gridded, 
                 'available': True, 
                 'installation': 'Native', 
                 'options': 'drop_nan: bool, mask_nan: float'}